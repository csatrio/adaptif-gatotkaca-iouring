//! The basic hook: an operation of one entry, and the future that waits for it.

use std::{
    fmt, io,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

use gatotkaca_iouring_contracts::{
    completion::to_result,
    errors::RingError,
    work::{Abandoned, Place},
};
use io_uring::squeue::Entry;

use super::{
    Shared,
    aside::{Aside, Taken, WhileAside},
    slots::{Found, Polled, Stored, Token},
};

/// One operation: how to ask the kernel for it, and what to make of the answer.
///
/// The value owns what the kernel works on (a buffer, a path, the file). [`Handle::start`](super::Handle::start) keeps it
/// in the [`Op`] future, and in the ring if the future is dropped early, until the kernel is done.
///
/// Exactly one of [`complete`](Self::complete), [`rejected`](Self::rejected) and [`discard`](Self::discard) is called.
/// The exception is a ring that was dropped and could not wait for the operation any longer: [`lost`](Self::lost) is called if
/// the future is polled after that, and the value is leaked otherwise.
///
/// # Safety
/// - Every pointer in the entry must stay valid until the operation's last completion, for as long as the value is not
///   dropped: also when the value is moved, and also when it is leaked. So it points to the heap or to static memory, not
///   into the value itself.
/// - The entry must work on an open file that the value keeps open.
/// - [`lost`](Self::lost) must neither free nor hand out memory that the entry points to: the kernel may still use it. It
///   leaks that memory, or returns the value as it is.
/// - The entry should not carry `IO_DRAIN`: see `start_entries`.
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

    /// The ring closed while the kernel was not done, and the future is polled: there will be no result. `Ok` is what the
    /// future returns then, for an operation that can say so without what the kernel may still use. `Err` hands the value
    /// back: it is leaked, and the future stays pending, which is what happens unless an operation says otherwise.
    ///
    /// One that owns a buffer of the caller cannot end: its output hands the buffer back. One that owns only memory of its
    /// own, such as an address, leaks it (`Box::leak`, `mem::forget`) and returns an error, mostly
    /// [`RingError::Closed`](super::RingError::Closed). What the kernel did meanwhile is not known: a file it opened stays
    /// open.
    fn lost(self) -> Result<Self::Output, Self>
    where
        Self: Sized,
    {
        Err(self)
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
/// If every slot of the ring is in use, the operation starts later: its future waits for a slot from when it is first polled. A
/// slot is in use until the future it belongs to returned or was dropped. So a task that starts more operations than there are
/// slots must not wait for one of the last before it polls the first. One whose result is not needed yet can be
/// [set aside](Self::set_aside), and then keeps its slot only while the kernel works on it.
///
/// Dropping it early asks the kernel to cancel the operation, the next time the ring is driven. What the operation owns is
/// kept until the kernel is done.
///
/// If the ring is dropped and the kernel does not finish the operation in time, the task that waits for it is woken, if the work that
/// [`Ring::close`](super::Ring::close) leaves is done, as a scheduler does it. What the future does then is for the operation to say
/// ([`Operation::lost`]). One without a buffer of the caller ends with an error, as those of `fs` and `net` do with `NotConnected`: an accept, a
/// connect, an open. One with a buffer never ends, as the buffer cannot be handed back while the kernel may write to it: whoever polls can ask
/// [`Handle::is_closed`](super::Handle::is_closed), and drop the future, which leaks the buffer. A future that is polled again after it ended
/// has nothing left to return, and stays pending.
#[must_use = "dropping an operation cancels it"]
pub struct Op<O: Operation> {
    shared: Rc<Shared>,
    stage: Stage<O>,
}

/// How far an [`Op`] is.
enum Stage<O> {
    /// The ring has it: the slot of the token waits for the kernel, which may be using what the operation owns.
    Started(Token, O),
    /// No slot was free: it has not started, and waits for one.
    Held(O, Box<Held>),
    /// Nobody waits for it at the moment.
    Aside(Rc<Aside<O>>),
    /// The entry could not be queued, which was not reported yet.
    Refused(O, io::Error),
    /// The future ended, and the operation is gone.
    Ended,
}

/// What an operation needs that waits for a slot.
struct Held {
    entry: Entry,
    place: Place,
}

/// What became of an operation that waited for a slot.
enum Turn {
    Started(Token),
    Waits,
    Refused(io::Error),
}

impl<O: Operation> Op<O> {
    #[inline]
    pub(super) fn start(shared: Rc<Shared>, mut operation: O) -> Self {
        // Code of the operation: called while the ring's state is not borrowed.
        let entry = operation.entry();
        let stage = match shared.start_new(&entry, O::CANCEL_ON_DROP) {
            Ok(token) => Stage::Started(token, operation),
            Err(error) => Self::not_started(&shared, operation, &entry, error),
        };
        Self { shared, stage }
    }

    #[cold]
    #[inline(never)]
    fn not_started(shared: &Shared, operation: O, entry: &Entry, error: io::Error) -> Stage<O> {
        if shared.has_line() || shared.lacks_slot() {
            Stage::Held(operation, Box::new(Held { entry: entry.clone(), place: Place::New }))
        } else {
            Stage::Refused(operation, error)
        }
    }

    /// Poll an operation in flight.
    #[inline]
    fn poll_started(&mut self, token: Token, waker: &Waker) -> Poll<O::Output> {
        // The operation stays in its place until the kernel is done, also if the code of a waker panics.
        let (res, flags) = match self.shared.poll(token, waker) {
            Polled::Ready(res, flags) => (res, flags),
            Polled::Lost => return self.poll_lost(),
            Polled::Waiting | Polled::NeedsWaker => return Poll::Pending,
        };
        match self.end() {
            Stage::Started(_, operation) => Poll::Ready(operation.complete(to_result(res), flags)),
            _ => Poll::Pending,
        }
    }

    /// Poll an operation that was in flight when the ring closed.
    #[cold]
    #[inline(never)]
    fn poll_lost(&mut self) -> Poll<O::Output> {
        match self.end() {
            Stage::Started(_, operation) => Self::lose(operation),
            stage => {
                self.stage = stage;
                Poll::Pending
            }
        }
    }

    /// What an operation makes of a ring that closed while the kernel had it. The future has ended: one that says nothing is never freed, and never
    /// polled with a result.
    fn lose(operation: O) -> Poll<O::Output> {
        match operation.lost() {
            Ok(output) => Poll::Ready(output),
            Err(operation) => {
                std::mem::forget(operation);
                Poll::Pending
            }
        }
    }

    /// Poll an operation that is not in flight. It can be after.
    #[cold]
    #[inline(never)]
    fn poll_not_started(&mut self, waker: &Waker) -> Poll<O::Output> {
        let turn = match &mut self.stage {
            Stage::Held(_, held) => self.shared.poll_held(held, O::CANCEL_ON_DROP, waker),
            Stage::Aside(_) => return self.poll_aside(waker),
            _ => Turn::Waits,
        };
        match (self.end(), turn) {
            (Stage::Held(operation, held), Turn::Started(token)) => {
                self.stage = Stage::Started(token, operation);
                // Code of the scheduler, which can panic: only now that the operation is kept for the kernel.
                self.shared.queue.leave_line(held.place);
                self.poll_started(token, waker)
            }
            (Stage::Held(operation, held), Turn::Waits) => {
                self.stage = Stage::Held(operation, held);
                Poll::Pending
            }
            (Stage::Held(operation, _), Turn::Refused(error)) | (Stage::Refused(operation, error), _) => {
                Poll::Ready(operation.rejected(error))
            }
            _ => Poll::Pending,
        }
    }

    /// Poll an operation that was set aside: from now on a task waits for it again.
    fn poll_aside(&mut self, waker: &Waker) -> Poll<O::Output> {
        let Stage::Aside(aside) = &self.stage else { return Poll::Pending };
        match aside.take(waker) {
            Taken::Back(token, operation) => {
                self.stage = Stage::Started(token, operation);
                self.poll_started(token, waker)
            }
            Taken::Over(operation, res, flags) => {
                self.stage = Stage::Ended;
                Poll::Ready(operation.complete(to_result(res), flags))
            }
            Taken::Lost(operation) => {
                self.stage = Stage::Ended;
                Self::lose(operation)
            }
            Taken::Not => Poll::Pending,
        }
    }

    /// Nobody waits for the result at the moment, but somebody may later: then poll this again, as if nothing had happened. Until then the task
    /// that polled it last is not woken, and the operation keeps its slot of the ring no longer than the kernel works on it.
    ///
    /// Without this an operation that is done keeps its slot until it is polled. If the tasks that would poll it all wait for a slot themselves,
    /// with something else, that is never. So call it for what goes on while its task does something else.
    ///
    /// With [`WhileAside::MayStop`] the scheduler may also have it cancelled if an operation waits for a slot and none is free (the setting
    /// [`stop_idle_multishot`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.stop_idle_multishot)): it then ends as after
    /// [`cancel`](Self::cancel), and can be started anew. One that waits for a slot itself keeps none, and is left as it is.
    pub fn set_aside(&mut self, meanwhile: WhileAside) {
        match self.end() {
            Stage::Started(token, operation) => self.stage = Stage::Aside(Aside::new(self.shared.clone(), token, operation)),
            stage => self.stage = stage,
        }
        if let Stage::Aside(aside) = &self.stage
            && meanwhile == WhileAside::MayStop
        {
            aside.offer();
        }
    }

    /// Ask the kernel to stop the operation, and keep the future: it still ends with what became of the operation, and hands back the
    /// buffer. That is how to give up without losing anything, as a receive can be done just before it is stopped.
    ///
    /// What was stopped ends with `ECANCELED`, or with `EINTR` if a worker of the kernel was waiting in it. A send or receive that did a
    /// part of its work tells how much. One that waits for a slot of the ring never starts, and is over at once: poll it again, as nobody
    /// is woken for that.
    pub fn cancel(&mut self) {
        match self.end() {
            Stage::Started(token, operation) => {
                self.stage = Stage::Started(token, operation);
                self.shared.cancel_or_later(token);
            }
            Stage::Held(operation, held) => {
                self.stage = Stage::Refused(operation, RingError::Cancelled.into());
                self.shared.queue.leave_line(held.place);
            }
            Stage::Aside(aside) => {
                let token = aside.token();
                self.stage = Stage::Aside(aside);
                self.shared.cancel_or_later(token);
            }
            stage => self.stage = stage,
        }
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
    /// Start an operation that was not refused before. It goes behind those that wait for a slot, if there are any.
    #[inline]
    fn start_new(&self, entry: &Entry, cancellable: bool) -> io::Result<Token> {
        if self.line.get() && self.has_line() {
            return Err(RingError::TooManyInFlight.into());
        }
        self.start_operation(entry, cancellable)
    }

    /// Start an operation that waits for a slot, or have it wait on. One that started is still in line: the caller takes it out.
    fn poll_held(&self, held: &mut Held, cancellable: bool, waker: &Waker) -> Turn {
        // One that waits already takes any slot it finds: that its place comes first is for the scheduler, which wakes the first.
        if held.place != Place::New || !self.has_line() {
            match self.start_operation(&held.entry, cancellable) {
                Ok(token) => return Turn::Started(token),
                Err(_) if self.lacks_slot() => {}
                Err(error) => {
                    self.queue.leave_line(held.place);
                    return Turn::Refused(error);
                }
            }
        }
        match self.queue.wait_in_line(held.place, waker) {
            Ok(place) => {
                held.place = place;
                self.line.set(true);
                Turn::Waits
            }
            Err(error) => Turn::Refused(error.into()),
        }
    }

    /// The result and flags of the operation of `token`, or the task of `waker` is woken once they are there. Or what else is the case.
    #[inline]
    fn poll(&self, token: Token, waker: &Waker) -> Polled {
        let first = self.core.borrow_mut().slots.poll(token, waker);
        match first {
            Polled::NeedsWaker if self.listen(token, waker) => Polled::Waiting,
            // The code of the waker drove the ring, and the operation completed.
            Polled::NeedsWaker => self.core.borrow_mut().slots.poll(token, waker),
            polled => polled,
        }
    }

    /// Have the task of `waker` woken by the operation of `token`. False if there is nothing to wait for any more.
    #[inline(never)]
    fn listen(&self, token: Token, waker: &Waker) -> bool {
        // Cloning and dropping a waker is code of the executor: done while the state is not borrowed.
        let waker = waker.clone();
        let stored = self.core.borrow_mut().slots.set_waker(token, waker);
        !matches!(stored, Stored::Refused(_))
    }

    /// Keep the data of an operation whose future is dropped until the kernel is done with it, and ask for that to be soon.
    fn keep(&self, token: Token, data: Box<dyn Abandoned>) {
        let kept = self.core.borrow_mut().slots.keep(token, data);
        match kept {
            Ok((was, cancel)) => {
                drop(was);
                if cancel {
                    // Nobody else knows of this operation any more, which may never end by itself.
                    self.cancel_or_later(token);
                }
            }
            // It was in flight just before. Should it not be: leaked, as the kernel may use it.
            Err(data) => std::mem::forget(data),
        }
    }
}

impl<O: Operation> Future for Op<O> {
    type Output = O::Output;

    #[inline]
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<O::Output> {
        match self.stage {
            Stage::Started(token, _) => self.poll_started(token, cx.waker()),
            _ => self.poll_not_started(cx.waker()),
        }
    }
}

impl<O: Operation> Drop for Op<O> {
    #[inline]
    fn drop(&mut self) {
        // As it is for most: nothing is left to do.
        if !matches!(self.stage, Stage::Ended) {
            self.give_up();
        }
    }
}

impl<O: Operation> Op<O> {
    /// The future is dropped before it ended.
    #[inline(never)]
    fn give_up(&mut self) {
        let (token, operation) = match self.end() {
            Stage::Started(token, operation) => (token, operation),
            Stage::Refused(operation, error) => return drop(operation.rejected(error)),
            Stage::Held(operation, held) => {
                self.shared.queue.leave_line(held.place);
                return drop(operation.rejected(RingError::TooManyInFlight.into()));
            }
            Stage::Aside(aside) => return aside.give_up(),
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
