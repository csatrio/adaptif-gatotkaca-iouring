//! The handle that starts operations on a ring, and the entries whose completions go elsewhere.

use std::{
    fmt, io,
    os::fd::{AsRawFd, RawFd},
    rc::{Rc, Weak},
};

use gatotkaca_iouring_contracts::{
    builder::GkRingBuilder,
    completion::{Completions, Ends},
    errors::RingError,
    work::{Backlog, Idle, Place},
};
use io_uring::{Submitter, squeue::Entry};

use super::shared::Shared;
use super::slots::{MAX_ENTRIES, Token};
use super::{Op, Operation};

/// Starts operations on a [`Ring`](super::Ring). Cheap to clone; each task keeps one.
///
/// A handle does not keep the ring open. After the [`Ring`](super::Ring) is dropped, what is started ends with an error.
#[derive(Clone)]
pub struct Handle {
    pub(super) shared: Rc<Shared>,
}

impl Handle {
    /// Start an operation. It reaches the kernel when the ring is next driven. If the queue is full, the scheduler can make
    /// room ([`WorkQueue::make_room`]). If every slot is in use ([`completions`](GkRingBuilder#structfield.completions)), the
    /// operation waits in line for one from when its future is first polled ([`WorkQueue::wait_in_line`]).
    ///
    /// If it cannot be started, the future tells so: it ends with what [`Operation::rejected`] makes of the error.
    ///
    /// [`WorkQueue::make_room`]: gatotkaca_iouring_contracts::work::WorkQueue::make_room
    /// [`WorkQueue::wait_in_line`]: gatotkaca_iouring_contracts::work::WorkQueue::wait_in_line
    pub fn start<O: Operation>(&self, operation: O) -> Op<O> {
        Op::start(self.shared.clone(), operation)
    }

    /// A future that ends with `error`, for an operation that turned out wrong before it could start. A caller then has one
    /// place where errors arrive, and gets its buffer back.
    pub fn reject<O: Operation>(&self, operation: O, error: io::Error) -> Op<O> {
        Op::rejected(self.shared.clone(), operation, error)
    }

    /// Start entries whose completions all go to `owner`: a multishot operation, a zero-copy send, a linked chain.
    ///
    /// The entries are queued back to back and never split over two submits, so a chain stays whole. Their `user_data` is
    /// set here. `owner` is kept until the last completion that `ends` tells of. On an error nothing was started: `InvalidInput` is for
    /// more entries than the submission queue holds, the others are those of [`RingError`].
    ///
    /// Do not set `IO_DRAIN`: the kernel holds back everything that is queued behind such an entry until its turn comes, and so the
    /// cancels. Until then nothing on the ring can be cancelled.
    ///
    /// # Safety
    /// - Every pointer in the entries must stay valid until the last completion, for as long as `owner` lives, also if it
    ///   is leaked.
    /// - The files the entries name must stay open that long.
    /// - `ends` must be true of the entries. If the ring took an earlier completion for the last one, it would let go of
    ///   `owner` too early.
    pub unsafe fn start_entries<const N: usize>(&self, entries: [Entry; N], ends: Ends, owner: Rc<dyn Completions>) -> io::Result<Token> {
        const { assert!(N > 0 && N <= MAX_ENTRIES, "between 1 and 127 entries can be started together") };
        // SAFETY: the caller's promise; the slot keeps the owner until the last completion.
        unsafe { self.shared.start(&entries, |vacant| vacant.owned(owner, N as u8, ends)) }
    }

    /// Ask the kernel to stop what `token` names. Its last completion still comes, often with `ECANCELED`.
    ///
    /// Between two entries of a chain the kernel finds nothing to stop, and goes on with the next. So it does with a multishot timeout that is
    /// just going off. A scheduler is told
    /// ([`WorkQueue::cancel_later`]) and asks again until it worked. An error means that nothing was asked, for want of room in the queue.
    ///
    /// [`WorkQueue::cancel_later`]: gatotkaca_iouring_contracts::work::WorkQueue::cancel_later
    pub fn cancel(&self, token: Token) -> io::Result<()> {
        self.shared.cancel(token)
    }

    /// Like [`cancel`](Self::cancel), for one that goes away and cannot ask again, such as a `drop`: if there is no room for it, the
    /// scheduler asks later ([`WorkQueue::cancel_later`]).
    ///
    /// [`WorkQueue::cancel_later`]: gatotkaca_iouring_contracts::work::WorkQueue::cancel_later
    pub fn cancel_or_later(&self, token: Token) {
        self.shared.cancel_or_later(token);
    }

    /// Whether operations wait for a slot. An entry that takes one now, and could do without, takes it from them.
    pub fn has_waiting(&self) -> bool {
        self.shared.line.get() && self.shared.has_line()
    }

    /// Nobody needs the entry of `owner` at the moment: the scheduler may ask it to stop when operations wait for a slot
    /// ([`WorkQueue::offer_slot`]). Returns [`Place::New`] if it never will.
    ///
    /// [`WorkQueue::offer_slot`]: gatotkaca_iouring_contracts::work::WorkQueue::offer_slot
    pub fn offer_slot(&self, owner: Weak<dyn Idle>) -> Place {
        self.shared.queue.offer_slot(owner)
    }

    /// The entry that was offered at `place` has ended ([`WorkQueue::withdraw_slot`]).
    ///
    /// [`WorkQueue::withdraw_slot`]: gatotkaca_iouring_contracts::work::WorkQueue::withdraw_slot
    pub fn withdraw_slot(&self, place: Place) {
        self.shared.queue.withdraw_slot(place);
    }

    /// Open an address for completions that no entry of this ring causes, such as messages of other rings
    /// (`IORING_OP_MSG_RING`) with the token's [`user_data`](Token::user_data). It takes a slot until it is closed; if none is
    /// free, it is refused with `OutOfMemory`.
    pub fn open_inbox(&self, owner: Rc<dyn Completions>) -> io::Result<Token> {
        let mut core = self.shared.core.borrow_mut();
        if core.closing || core.uring.is_none() {
            return Err(RingError::Closed.into());
        }
        Ok(core.slots.vacant()?.inbox(owner))
    }

    /// Queue an entry whose completions go to the inbox `token`, like messages. The inbox has a slot already and keeps it, so this never
    /// lacks one: for something that has to be possible at any time. Several can be under way, and what tells them apart is their results.
    ///
    /// The ring knows nothing of such an entry. Its shutdown neither cancels it nor waits for it, and nothing is kept for it. `InvalidInput` is
    /// for a token that names no open inbox; if the queue is full, it is as for [`start`](Self::start).
    ///
    /// # Safety
    /// - Every pointer in the entry must stay valid until its last completion, or for as long as the kernel uses it if that is less. That can
    ///   be after the inbox and the ring were closed.
    /// - The files the entry names must stay open that long.
    pub unsafe fn start_for_inbox(&self, token: Token, entry: Entry) -> io::Result<()> {
        let (shared, entry) = (&self.shared, entry.user_data(token.user_data()));
        // SAFETY: the caller's promise.
        let first = unsafe { shared.core.borrow_mut().queue_for_inbox(token, &entry) };
        if first != Err(RingError::QueueFull) {
            return Ok(first?);
        }
        shared.queue.make_room(&**shared, 1)?;
        // SAFETY: the caller's promise.
        let second = unsafe { shared.core.borrow_mut().queue_for_inbox(token, &entry) };
        Ok(second?)
    }

    /// Close an inbox and let go of its owner. What still arrives for it is ignored.
    pub fn close_inbox(&self, token: Token) {
        let closed = self.shared.core.borrow_mut().slots.close_inbox(token);
        drop(closed);
    }

    /// Whether the ring is closed: what is in flight never ends any more, and nothing can be started.
    pub fn is_closed(&self) -> bool {
        self.shared.fd.get() < 0
    }

    /// Whether both are of one ring.
    pub fn is_same(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.shared, &other.shared)
    }

    /// What the ring was built with. An operation of another crate can read it, as those of `fs` and `net` do.
    pub fn settings(&self) -> &GkRingBuilder {
        &self.shared.settings
    }

    /// What waits to go to the kernel, and what the kernel keeps back. Nothing once the ring is closed.
    pub fn backlog(&self) -> Backlog {
        let mut core = self.shared.core.borrow_mut();
        let Ok(uring) = core.uring() else { return Backlog::default() };
        let queue = uring.submission();
        Backlog { entries: queue.len(), task_work: queue.taskrun(), overflow: queue.cq_overflow() }
    }

    /// Whether `token` names an inbox that is open.
    pub fn is_inbox(&self, token: Token) -> bool {
        self.shared.core.borrow_mut().slots.is_inbox(token)
    }

    /// Call the kernel interface of the ring, to register buffers, files or buffer rings. It is always the same `Submitter`, so what
    /// that notes, such as a registered descriptor of the ring, lasts.
    ///
    /// # Panics
    /// If `f` uses the ring in any other way than through its argument.
    pub fn with_submitter<R>(&self, f: impl FnOnce(&mut Submitter<'_>) -> R) -> io::Result<R> {
        let mut core = self.shared.core.borrow_mut();
        Ok(f(core.uring()?.submitter()))
    }
}

/// The ring's own file descriptor, for messages to it. -1 once the ring is closed.
impl AsRawFd for Handle {
    fn as_raw_fd(&self) -> RawFd {
        self.shared.fd.get()
    }
}

impl fmt::Debug for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handle").field("fd", &self.as_raw_fd()).finish()
    }
}
