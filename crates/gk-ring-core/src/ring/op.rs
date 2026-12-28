//! The basic hook: an operation of one entry, and the future that waits for it.

use std::{
    fmt, io,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

use gk_ring_contracts::{completion::to_result, work::Abandoned};
use io_uring::squeue::Entry;

use super::{
    Shared,
    slots::{Dropped, Polled, Token},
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

    /// The entry never reached the kernel: the queue stayed full, or the ring was dropped.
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
    /// `None` once the future ended.
    operation: Option<O>,
    state: Started,
}

enum Started {
    Yes(Token),
    /// The entry could not be queued. `None` once reported.
    No(Option<io::Error>),
}

impl<O: Operation> Op<O> {
    pub(super) fn start(shared: Rc<Shared>, mut operation: O) -> Self {
        // Code of the operation: called while the ring's state is not borrowed.
        let entry = operation.entry();
        let state = match shared.start_operation(entry, O::CANCEL_ON_DROP) {
            Ok(token) => Started::Yes(token),
            Err(error) => Started::No(Some(error)),
        };
        Self { shared, operation: Some(operation), state }
    }

    pub(super) fn rejected(shared: Rc<Shared>, operation: O, error: io::Error) -> Self {
        Self { shared, operation: Some(operation), state: Started::No(Some(error)) }
    }

    /// End the future with what `output` makes of the operation. If it ended before, the operation is gone: pending.
    fn end(&mut self, output: impl FnOnce(O) -> O::Output) -> Poll<O::Output> {
        match self.operation.take() {
            Some(operation) => Poll::Ready(output(operation)),
            None => Poll::Pending,
        }
    }
}

impl<O: Operation> Future for Op<O> {
    type Output = O::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O::Output> {
        let this = &mut *self;
        let token = match &mut this.state {
            Started::Yes(token) => *token,
            Started::No(error) => {
                return match error.take() {
                    Some(error) => this.end(|operation| operation.rejected(error)),
                    None => Poll::Pending,
                };
            }
        };
        // Once the future ended, the token names nothing, and the table answers `Waiting`.
        loop {
            let polled = this.shared.core.borrow_mut().slots.poll(token, cx.waker());
            match polled {
                Polled::Ready(res, flags) => return this.end(|operation| operation.complete(to_result(res), flags)),
                Polled::Waiting => return Poll::Pending,
                Polled::NeedsWaker => {
                    // Cloning and dropping a waker is code of the executor: done while the state is not borrowed. If the
                    // operation completed meanwhile, look again.
                    let waker = cx.waker().clone();
                    let stored = this.shared.core.borrow_mut().slots.set_waker(token, waker);
                    if stored.is_ok() {
                        return Poll::Pending;
                    }
                }
            }
        }
    }
}

impl<O: Operation> Drop for Op<O> {
    fn drop(&mut self) {
        let Some(operation) = self.operation.take() else { return };
        let token = match &mut self.state {
            Started::Yes(token) => *token,
            Started::No(error) => {
                if let Some(error) = error.take() {
                    drop(operation.rejected(error));
                }
                return;
            }
        };
        let operation = Box::new(Unawaited(operation));
        let dropped = self.shared.core.borrow_mut().slots.abandon(token, operation);
        match dropped {
            Dropped::Kept { waker, cancel } => {
                drop(waker);
                if cancel {
                    // Without room for the cancel the operation runs to its own end.
                    let _ = self.shared.cancel(token);
                }
            }
            Dropped::Done(operation, res, flags) => operation.discard(res, flags),
            Dropped::Lost(operation) => std::mem::forget(operation),
        }
    }
}

impl<O: Operation> fmt::Debug for Op<O> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Op").finish_non_exhaustive()
    }
}
