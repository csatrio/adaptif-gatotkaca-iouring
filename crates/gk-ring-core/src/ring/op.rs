//! The basic hook: an operation of one entry, and the future that waits for it.

use std::{
    fmt, io,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker, ready},
};

use gk_ring_contracts::{completion::to_result, work::Abandoned};
use io_uring::squeue::Entry;

use super::{
    Shared,
    slots::{Found, Polled, Stored, Token},
};

/// One operation: how to ask the kernel for it, and what to make of the answer.
///
/// The value owns what the kernel works on (a buffer, a path, the file). [`Handle::start`](super::Handle::start) keeps it
/// in the [`Op`] future, and in the ring if the future is dropped early, until the kernel is done.
///
/// Exactly one of [`complete`](Self::complete), [`rejected`](Self::rejected) and [`discard`](Self::discard) is called.
/// The exception is a ring that was dropped and could not wait for the operation any longer: the value is then leaked.
///
/// # Safety
/// - Every pointer in the entry must stay valid until the operation's last completion, for as long as the value is not
///   dropped: also when the value is moved, and also when it is leaked. So it points to the heap or to static memory, not
///   into the value itself.
/// - The entry must work on an open file that the value keeps open.
/// - The entry must end by itself, not be part of a linked chain and not carry `CQE_SKIP_SUCCESS`: chains go through
///   [`Handle::start_entries`](super::Handle::start_entries).
pub unsafe trait Operation: Unpin + 'static {
    /// What the future returns, e.g. a result and the buffer.
    type Output;

    /// Whether dropping the future asks the kernel to stop the operation. False for one that must happen, like a close.
    const CANCEL_ON_DROP: bool = true;

    /// The entry to submit. Its `user_data` is set by the ring. Called once.
    fn entry(&mut self) -> Entry;

    /// The kernel is done. `flags` are the `IORING_CQE_F_*` flags. If it posted several completions, this is the first
    /// result, handed on after the last one came.
    fn complete(self, result: io::Result<u32>, flags: u32) -> Self::Output;

    /// The entry never reached the kernel, mostly for a reason of [`RingError`](super::RingError).
    fn rejected(self, error: io::Error) -> Self::Output
    where
        Self: Sized,
    {
        self.complete(Err(error), 0)
    }

    /// The kernel is done, but the future was dropped. Release what the result carries, e.g. close a file descriptor.
    fn discard(self, result: io::Result<u32>, flags: u32)
    where
        Self: Sized,
    {
        let _ = (result, flags);
    }
}

/// An operation whose future was dropped.
struct Unawaited<O>(O);

impl<O: Operation> Abandoned for Unawaited<O> {
    fn discard(self: Box<Self>, res: i32, flags: u32) {
        self.0.discard(to_result(res), flags);
    }
}

/// An operation in flight. The future ends when the kernel is done with it.
///
/// Dropping it early asks the kernel to cancel the operation, the next time the ring is driven. What the operation owns is
/// kept until the kernel is done.
///
/// If the ring is dropped and the kernel does not finish the operation in time, the future never ends: the buffer cannot
/// be handed back safely. A future that is polled again after it ended has nothing left to return, and stays pending.
#[must_use = "dropping an operation cancels it"]
pub struct Op<O: Operation> {
    shared: Rc<Shared>,
    stage: Stage<O>,
}

/// How far an [`Op`] is.
enum Stage<O> {
    /// The ring has it: the slot of the token waits for the kernel, which may be using what the operation owns.
    Started(Token, O),
    /// The entry could not be queued, which was not reported yet.
    Refused(O, io::Error),
    /// The future ended, and the operation is gone.
    Ended,
}

impl<O: Operation> Op<O> {
    pub(super) fn start(shared: Rc<Shared>, mut operation: O) -> Self {
        // Code of the operation: called while the ring's state is not borrowed.
        let entry = operation.entry();
        let stage = match shared.start_operation(&entry, O::CANCEL_ON_DROP) {
            Ok(token) => Stage::Started(token, operation),
            Err(error) => Stage::Refused(operation, error),
        };
        Self { shared, stage }
    }

    pub(super) fn rejected(shared: Rc<Shared>, operation: O, error: io::Error) -> Self {
        Self { shared, stage: Stage::Refused(operation, error) }
    }

    /// End the future, and hand out how far it was.
    fn end(&mut self) -> Stage<O> {
        std::mem::replace(&mut self.stage, Stage::Ended)
    }
}

impl Shared {
    /// The result and flags of the operation of `token`, or the task of `waker` is woken once they are there.
    fn poll(&self, token: Token, waker: &Waker) -> Poll<(i32, u32)> {
        let polled = self.core.borrow_mut().slots.poll(token, waker);
        match polled {
            Polled::Ready(res, flags) => Poll::Ready((res, flags)),
            Polled::Waiting => Poll::Pending,
            Polled::NeedsWaker => self.listen(token, waker),
        }
    }

    /// Have the task of `waker` woken by the operation of `token`.
    #[inline(never)]
    fn listen(&self, token: Token, waker: &Waker) -> Poll<(i32, u32)> {
        // Cloning and dropping a waker is code of the executor: done while the state is not borrowed.
        let waker = waker.clone();
        let stored = self.core.borrow_mut().slots.set_waker(token, waker);
        let polled = match stored {
            Stored::First => return Poll::Pending,
            Stored::Replaced(old) => {
                drop(old);
                return Poll::Pending;
            }
            // That code drove the ring, and the operation completed.
            Stored::Refused(waker) => self.core.borrow_mut().slots.poll(token, &waker),
        };
        match polled {
            Polled::Ready(res, flags) => Poll::Ready((res, flags)),
            Polled::Waiting | Polled::NeedsWaker => Poll::Pending,
        }
    }

    /// Keep the data of an operation whose future is dropped until the kernel is done with it, and ask for that to be soon.
    fn keep(&self, token: Token, data: Box<dyn Abandoned>) {
        let kept = self.core.borrow_mut().slots.keep(token, data);
        match kept {
            Ok((was, cancel)) => {
                drop(was);
                if cancel {
                    // Without room for the cancel the operation runs to its own end.
                    let _ = self.cancel(token);
                }
            }
            // It was in flight just before. Should it not be: leaked, as the kernel may use it.
            Err(data) => std::mem::forget(data),
        }
    }
}

impl<O: Operation> Future for Op<O> {
    type Output = O::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O::Output> {
        let Stage::Started(token, _) = self.stage else {
            return match self.end() {
                Stage::Refused(operation, error) => Poll::Ready(operation.rejected(error)),
                _ => Poll::Pending,
            };
        };
        // The operation stays in its place until the kernel is done, also if the code of a waker panics.
        let (res, flags) = ready!(self.shared.poll(token, cx.waker()));
        match self.end() {
            Stage::Started(_, operation) => Poll::Ready(operation.complete(to_result(res), flags)),
            _ => Poll::Pending,
        }
    }
}

impl<O: Operation> Drop for Op<O> {
    fn drop(&mut self) {
        let (token, operation) = match self.end() {
            Stage::Started(token, operation) => (token, operation),
            Stage::Refused(operation, error) => return drop(operation.rejected(error)),
            Stage::Ended => return,
        };
        let found = self.shared.core.borrow_mut().slots.abandon(token);
        match found {
            Found::Done(res, flags) => operation.discard(to_result(res), flags),
            Found::InFlight => self.shared.keep(token, Box::new(Unawaited(operation))),
            Found::Lost => std::mem::forget(operation),
        }
    }
}

impl<O: Operation> fmt::Debug for Op<O> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Op").finish_non_exhaustive()
    }
}
