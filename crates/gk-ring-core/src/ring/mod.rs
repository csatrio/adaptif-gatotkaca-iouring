//! The ring, and the hooks that operations and advanced features plug into.
//!
//! | To add | Use |
//! |---|---|
//! | an operation with one entry and one result | [`Operation`], [`Handle::start`] |
//! | multishot operations, zero-copy sends, linked chains | [`Completions`], [`Handle::start_entries`] |
//! | registered buffers and files, buffer rings | [`Handle::with_submitter`], [`AsTarget`](gk_ring_contracts::target::AsTarget) |
//! | messages from other rings | [`Handle::open_inbox`] |
//! | entries that come and go in one slot, which is kept for them | [`Handle::start_for_inbox`] |
//! | the same with ready-made entries, there only if the kernel has the feature | [`advanced`](crate::advanced) |
//! | a scheduler: when to enter, try again, wait and do the work of completions | [`WorkQueue`], the methods of [`Ring`] |

mod aside;
mod fd;
mod op;
mod slots;
mod uring;

use std::{
    cell::{Cell, RefCell},
    fmt, io, mem,
    ops::Deref,
    os::fd::{AsRawFd, RawFd},
    rc::{Rc, Weak},
    task::{Poll, Waker},
    time::Duration,
};

use gk_ring_contracts::{
    builder::{GkRingBuilder, IoPoll, SqPoll, TaskRun},
    completion::{Completions, Ends},
    errors::{self, RingError},
    timer::{Deadline, Timer, Timers},
    work::{Backlog, Idle, Missed, Place, Reaped, Steps, Wait, WorkQueue},
};
use io_uring::{
    EnterFlags, IoUring, Submitter, opcode,
    squeue::{Entry, SubmissionQueue},
    types::{SubmitArgs, Timespec},
};

#[cfg(any(feature = "fs", feature = "net"))]
pub(crate) use self::fd::opened;
pub use self::{
    aside::WhileAside,
    fd::{Close, SharedFd},
    op::{Op, Operation},
    slots::Token,
};
use self::{
    slots::{MAX_ENTRIES, Slots, Vacant, cancel_user_data, entry_user_data},
    uring::Uring,
};

// The contracts know the numbers of Linux without `libc`.
const _: () = assert!(errors::EBUSY == libc::EBUSY && errors::EAFNOSUPPORT == libc::EAFNOSUPPORT);
const _: () = assert!(errors::EAGAIN == libc::EAGAIN && errors::ECANCELED == libc::ECANCELED);

/// What the ring and its handles share.
struct Shared {
    /// Never borrowed while code of a caller runs, except in [`Handle::with_submitter`].
    core: RefCell<Core>,
    /// Takes what the reaped completions leave to do, in the order they came, and is asked for room in a full queue.
    queue: Rc<dyn WorkQueue>,
    /// Operations wait in line for a slot, or did: only the scheduler knows. While false, starting one asks nobody.
    line: Cell<bool>,
    /// -1 once the ring is closed.
    fd: Cell<RawFd>,
    settings: GkRingBuilder,
}

struct Core {
    // OPTION: closing the ring takes it away, while handles that outlive the ring still share this state.
    uring: Option<Uring>,
    /// The ring is shut down: nothing new is started.
    closing: bool,
    slots: Slots,
}

impl Core {
    fn uring(&mut self) -> Result<&mut Uring, RingError> {
        self.uring.as_mut().ok_or(RingError::Closed)
    }

    /// The submission queue, if it has room for `entries` more.
    #[inline]
    fn room(uring: &mut Uring, entries: usize) -> Result<SubmissionQueue<'_>, RingError> {
        let queue = uring.submission();
        if entries <= queue.capacity() - queue.len() {
            Ok(queue)
        } else if entries <= queue.capacity() {
            Err(RingError::QueueFull)
        } else {
            // It can never have it.
            Err(RingError::InvalidArgument)
        }
    }

    /// Take every completion off the queue. Runs none of the work: that goes to `queue`.
    fn reap(&mut self, queue: &dyn WorkQueue) -> usize {
        let Some(uring) = &mut self.uring else { return 0 };
        let mut count = 0;
        for cqe in uring.completion() {
            count += 1;
            match self.slots.complete(cqe.user_data(), cqe.result(), cqe.flags()) {
                Reaped::Work(work) => queue.push(work),
                Reaped::Cancel(id, missed) => queue.cancel_later(id, missed),
                Reaped::Nothing | Reaped::Empty => {}
            }
        }
        count
    }

    /// Take one completion off the queue.
    #[inline]
    fn reap_one(&mut self) -> Reaped {
        let Some(uring) = &mut self.uring else { return Reaped::Empty };
        match uring.completion().next() {
            Some(cqe) => self.slots.complete(cqe.user_data(), cqe.result(), cqe.flags()),
            None => Reaped::Empty,
        }
    }

    /// Queue `entries` back to back, for the slot that is handed out: the caller fills it at once. All or none.
    ///
    /// # Safety
    /// As for [`Handle::start_entries`].
    #[inline]
    unsafe fn queue<const N: usize>(&mut self, entries: &[Entry; N]) -> Result<Vacant<'_>, RingError> {
        let uring = match &mut self.uring {
            Some(uring) if !self.closing => uring,
            _ => return Err(RingError::Closed),
        };
        let mut queue = Self::room(uring, N)?;
        let vacant = self.slots.vacant()?;
        let token = vacant.token();
        for (number, entry) in entries.iter().enumerate() {
            let entry = entry.clone().user_data(entry_user_data(token, number));
            // SAFETY: the caller's promise. There is room for all, so that this ends with all of them queued.
            unsafe { queue.push(&entry) }.map_err(|_| RingError::QueueFull)?;
        }
        Ok(vacant)
    }

    /// Queue an entry whose completions go to the inbox `token`.
    ///
    /// # Safety
    /// As for [`Handle::start_for_inbox`].
    unsafe fn queue_for_inbox(&mut self, token: Token, entry: &Entry) -> Result<(), RingError> {
        let uring = match &mut self.uring {
            Some(uring) if !self.closing => uring,
            _ => return Err(RingError::Closed),
        };
        if !self.slots.is_inbox(token) {
            return Err(RingError::InvalidArgument);
        }
        let mut queue = Self::room(uring, 1)?;
        // SAFETY: the caller's promise.
        unsafe { queue.push(entry) }.map_err(|_| RingError::QueueFull)
    }

    /// Queue a cancel for each entry of `token`. All or none.
    fn cancel(&mut self, token: Token) -> Result<(), RingError> {
        let entries = self.slots.cancel_count(token);
        if entries == 0 {
            return Ok(());
        }
        let mut queue = Self::room(self.uring()?, entries.into())?;
        for entry in 0..entries {
            // Each answer counts: the entries need not be a chain, and any of them can be the one that was not found.
            let cancel = opcode::AsyncCancel::new(entry_user_data(token, entry.into())).build().user_data(cancel_user_data(token));
            // SAFETY: a cancel points to no memory.
            unsafe { queue.push(&cancel) }.map_err(|_| RingError::QueueFull)?;
        }
        Ok(())
    }

    /// Sleep until the completions `wait` asks for are there or `timeout` is over, after the queued entries were handed over if
    /// `submit` says so. A signal is the error `EINTR`.
    #[inline]
    fn sleep(&mut self, wait: Wait, timeout: Duration, submit: bool) -> io::Result<()> {
        // The kernel counts the seconds with a sign: it would take more than that for a time that is over.
        let limited = i64::try_from(timeout.as_secs()).is_ok();
        let mut args = SubmitArgs::new();
        // The kernel would sleep for `at_most` in any case, also beyond a `timeout` that is over before.
        if !wait.at_most.is_zero() && wait.at_most < timeout {
            // UNWRAP: does not panic. More microseconds than the kernel can be told (71 minutes) become the most it can.
            args = args.min_wait_usec(u32::try_from(wait.at_most.as_micros()).unwrap_or(u32::MAX).max(1));
        }
        let timeout = Timespec::from(timeout);
        if limited {
            args = args.timespec(&timeout);
        }
        let (submitter, completions) = (self.uring()?.submitter(), wait.completions.max(1));
        let result = if submit {
            submitter.submit_with_args(completions as usize, &args)
        } else {
            let flags = EnterFlags::GETEVENTS | EnterFlags::EXT_ARG;
            // SAFETY: `SubmitArgs` is the argument that `EXT_ARG` announces, and lives as long as the call, with the time in it. No
            // entry is submitted.
            unsafe { submitter.enter(0, completions, flags.bits(), Some(&args)) }
        };
        match result {
            // The time the caller gave.
            Err(error) if error.raw_os_error() == Some(libc::ETIME) => Ok(()),
            result => result.map(drop),
        }
    }
}

impl Shared {
    /// Queue `entries` and have `fill` put in the slot for their completions what waits for them. If the queue is full, the
    /// scheduler is asked for room, once.
    ///
    /// On an error `fill` is dropped after the borrow of the core is over, as a parameter is: an owner can be in it.
    ///
    /// # Safety
    /// As for [`Handle::start_entries`]; what the entries need lives in the slot or in the [`Op`].
    #[inline]
    unsafe fn start<const N: usize>(&self, entries: &[Entry; N], fill: impl FnOnce(Vacant<'_>) -> Token) -> io::Result<Token> {
        let mut core = self.core.borrow_mut();
        // SAFETY: the caller's promise.
        match unsafe { core.queue(entries) } {
            Ok(vacant) => return Ok(fill(vacant)),
            Err(RingError::QueueFull) => {}
            Err(error) => return Err(error.into()),
        }
        drop(core);
        // SAFETY: the caller's promise.
        unsafe { self.start_with_room(entries, fill) }
    }

    /// The rest of [`start`](Self::start) when the queue is full. Apart, so that the ordinary way stays short.
    ///
    /// # Safety
    /// As for `start`.
    #[cold]
    #[inline(never)]
    unsafe fn start_with_room<const N: usize>(&self, entries: &[Entry; N], fill: impl FnOnce(Vacant<'_>) -> Token) -> io::Result<Token> {
        self.queue.make_room(self, N)?;
        let mut core = self.core.borrow_mut();
        // On a line of its own: within the call, an error would drop `fill` before the borrow ends.
        // SAFETY: the caller's promise.
        let vacant = unsafe { core.queue(entries) }?;
        Ok(fill(vacant))
    }

    #[inline]
    fn start_operation(&self, entry: &Entry, cancellable: bool) -> io::Result<Token> {
        // SAFETY: `Operation` is unsafe to implement: the pointers are valid while the operation lives. It lives in the
        // `Op`, then in the slot, and is leaked if neither can wait for the kernel.
        unsafe { self.start(std::array::from_ref(entry), |vacant| vacant.operation(cancellable)) }
    }

    /// Whether operations wait in line for a slot.
    #[cold]
    fn has_line(&self) -> bool {
        let waits = self.line.get() && self.queue.has_line();
        self.line.set(waits);
        waits
    }

    /// Whether nothing but a slot is missing to start something.
    fn lacks_slot(&self) -> bool {
        let core = self.core.borrow();
        core.uring.is_some() && !core.closing && core.slots.free(1) == 0
    }

    fn cancel(&self, token: Token) -> io::Result<()> {
        let first = self.core.borrow_mut().cancel(token);
        if first != Err(RingError::QueueFull) {
            return Ok(first?);
        }
        let entries = self.core.borrow_mut().slots.cancel_count(token);
        self.queue.make_room(self, entries.into())?;
        // Making room can have reaped its completion: the core counts anew.
        let second = self.core.borrow_mut().cancel(token);
        Ok(second?)
    }

    /// Cancel `token`, or have the scheduler do it later if there is no room for it.
    fn cancel_or_later(&self, token: Token) {
        let later = Later(&*self.queue, token);
        if self.cancel(token).is_ok() {
            mem::forget(later);
        }
    }
}

/// Has the scheduler cancel something later when it is dropped: also if making room for the cancel panics, which runs code of others.
struct Later<'a>(&'a dyn WorkQueue, Token);

impl Drop for Later<'_> {
    fn drop(&mut self) {
        self.0.cancel_later(self.1.0, Missed::First);
    }
}

/// As the kernel takes the time of [`SqPoll`]. Zero would be its own default, a whole second.
fn idle_millis(idle: Duration) -> u32 {
    // UNWRAP: does not panic. More than the kernel can be told (49 days) becomes the most it can.
    u32::try_from(idle.as_micros().div_ceil(1000)).unwrap_or(u32::MAX).max(1)
}

impl Steps for Shared {
    fn room(&self) -> usize {
        let mut core = self.core.borrow_mut();
        let Ok(uring) = core.uring() else { return 0 };
        let queue = uring.submission();
        queue.capacity() - queue.len()
    }

    fn submit(&self) -> io::Result<()> {
        self.core.borrow_mut().uring()?.submitter().submit().map(drop)
    }

    fn wait_for_room(&self) -> io::Result<()> {
        let mut core = self.core.borrow_mut();
        let uring = core.uring()?;
        if uring.params().is_setup_sqpoll() { uring.submitter().squeue_wait().map(drop) } else { Ok(()) }
    }

    fn reap(&self) -> usize {
        self.core.borrow_mut().reap(&*self.queue)
    }
}

/// Starts operations on a [`Ring`]. Cheap to clone; each task keeps one.
///
/// A handle does not keep the ring open. After the [`Ring`] is dropped, what is started ends with an error.
#[derive(Clone)]
pub struct Handle {
    shared: Rc<Shared>,
}

impl Handle {
    /// Start an operation. It reaches the kernel when the ring is next driven. If the queue is full, the scheduler can make
    /// room ([`WorkQueue::make_room`]). If every slot is in use ([`completions`](GkRingBuilder#structfield.completions)), the
    /// operation waits in line for one from when its future is first polled ([`WorkQueue::wait_in_line`]).
    ///
    /// If it cannot be started, the future tells so: it ends with what [`Operation::rejected`] makes of the error.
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
    pub fn cancel(&self, token: Token) -> io::Result<()> {
        self.shared.cancel(token)
    }

    /// Like [`cancel`](Self::cancel), for one that goes away and cannot ask again, such as a `drop`: if there is no room for it, the
    /// scheduler asks later ([`WorkQueue::cancel_later`]).
    pub fn cancel_or_later(&self, token: Token) {
        self.shared.cancel_or_later(token);
    }

    /// Whether operations wait for a slot. An entry that takes one now, and could do without, takes it from them.
    pub fn has_waiting(&self) -> bool {
        self.shared.line.get() && self.shared.has_line()
    }

    /// Nobody needs the entry of `owner` at the moment: the scheduler may ask it to stop when operations wait for a slot
    /// ([`WorkQueue::offer_slot`]). Returns [`Place::New`] if it never will.
    pub fn offer_slot(&self, owner: Weak<dyn Idle>) -> Place {
        self.shared.queue.offer_slot(owner)
    }

    /// The entry that was offered at `place` has ended ([`WorkQueue::withdraw_slot`]).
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

/// The timers of the ring, which whoever drives it keeps ([`WorkQueue::timers`]). `gk-ring-timers` has the futures.
impl Timers for Handle {
    fn poll_timer(&self, timer: &mut Timer, end: Deadline, waker: &Waker) -> Poll<Result<(), RingError>> {
        self.shared.queue.timers().poll_timer(timer, end, waker)
    }

    fn move_timer(&self, timer: &mut Timer, end: Deadline) {
        self.shared.queue.timers().move_timer(timer, end);
    }

    fn drop_timer(&self, timer: Timer) {
        self.shared.queue.timers().drop_timer(timer);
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

/// An io_uring ring: what drives it. It derefs to the [`Handle`] that starts operations.
///
/// It is the bridge between the kernel and its user, and decides nothing: when to enter the kernel, whether to try again after an
/// error, how long to sleep, when the work of completions is done and how long to wait at the end is for a scheduler, such as
/// that of `gk-ring-scheduler`. One round is [`submit`](Self::submit) or
/// [`submit_and_wait`](Self::submit_and_wait), then the completions: each with [`reap_one`](Self::reap_one) and its work at once, or
/// all with [`reap`](Self::reap) and then the work in the [`WorkQueue`].
///
/// Dropping it closes it at once. Memory the kernel might still use is leaked, and an operation in flight never ends: call
/// [`shut_down`](Self::shut_down) first, until nothing is left.
pub struct Ring {
    handle: Handle,
}

impl Ring {
    /// Build a ring. It belongs to this thread. What completions leave to do goes to `queue`.
    pub fn build(settings: &GkRingBuilder, queue: Rc<dyn WorkQueue>) -> io::Result<Self> {
        let mut builder = IoUring::builder();
        // Not a setting: a ring cannot leave its thread.
        builder.setup_single_issuer();
        // Nor this: entries are always submitted in order, so the kernel need not look up which is next.
        builder.setup_no_sqarray();
        // `needs_submit` reads the flag that `setup_taskrun_flag` asks for.
        match (settings.sq_poll, settings.task_run) {
            (SqPoll::Off, TaskRun::Deferred) => {
                builder.setup_defer_taskrun().setup_taskrun_flag();
            }
            (SqPoll::Off, TaskRun::Cooperative) => {
                builder.setup_coop_taskrun().setup_taskrun_flag();
            }
            (SqPoll::Off, TaskRun::Immediate) => {}
            // The work is done on the thread of the kernel: it refuses to be told when this one should.
            (SqPoll::On { idle }, _) => {
                builder.setup_sqpoll(idle_millis(idle));
            }
            (SqPoll::Pinned { idle, cpu }, _) => {
                builder.setup_sqpoll(idle_millis(idle)).setup_sqpoll_cpu(cpu);
            }
        }
        match settings.io_poll {
            IoPoll::Off => {}
            IoPoll::Spin => {
                builder.setup_iopoll();
            }
            IoPoll::Hybrid => {
                builder.setup_iopoll().setup_hybrid_iopoll();
            }
        }
        if settings.submit_all {
            builder.setup_submit_all();
        }
        builder.setup_cqsize(settings.completions);
        let mut uring = Uring::new(builder.build(settings.entries)?);
        let params = uring.params();
        let needed = [
            params.is_feature_nodrop(),
            params.is_feature_submit_stable(),
            params.is_feature_ext_arg(),
            params.is_feature_skip_cqe_on_success(),
            params.is_feature_min_timeout(),
        ];
        if needed.contains(&false) {
            return Err(RingError::KernelTooOld.into());
        }
        // As many as the kernel has room for completions, which can be more than were asked for: an operation in flight always has
        // room for its answer.
        let slots = Slots::new(params.cq_entries());
        if settings.register_ring_fd {
            // Not an error: without a place in the table of this thread the ring only takes a little longer to enter the kernel.
            // `register_ring_fd` of `advanced` tells whether it has one.
            let _ = uring.submitter().register_ring_fd();
        }
        let fd = Cell::new(uring.as_raw_fd());
        let core = RefCell::new(Core { uring: Some(uring), closing: false, slots });
        Ok(Self { handle: Handle { shared: Rc::new(Shared { core, queue, line: Cell::new(false), fd, settings: settings.clone() }) } })
    }

    /// How many slots are free, counted up to `at_most`: so many operations can start before the next has to wait for one.
    pub fn free_slots(&self, at_most: usize) -> usize {
        self.handle.shared.core.borrow().slots.free(at_most)
    }

    /// Whether there is a reason to enter the kernel: entries are queued, or it holds completions back. With [`IoPoll`] there always
    /// is, unless the thread of [`SqPoll`] does it: the kernel looks whether an operation is done only when it is entered.
    pub fn needs_submit(&self) -> bool {
        let mut core = self.handle.shared.core.borrow_mut();
        let Ok(uring) = core.uring() else { return false };
        if uring.params().is_setup_iopoll() && !uring.params().is_setup_sqpoll() {
            return true;
        }
        let queue = uring.submission();
        !queue.is_empty() || queue.taskrun() || queue.cq_overflow()
    }

    /// Hand the queued entries to the kernel, once and without waiting. On an error those it did not take stay queued: after
    /// `EBUSY` or `EAGAIN` there can be room for them once completions were reaped, and after `EINTR` at once.
    ///
    /// With [`SqPoll`] the thread of the kernel takes them, a little later: this only wakes it if it sleeps.
    pub fn submit(&self) -> io::Result<()> {
        self.handle.shared.submit()
    }

    /// Hand the queued entries to the kernel and sleep: until the completions `wait` asks for are there, or `timeout` is
    /// over, which is no error. `Duration::MAX` is no limit. A signal is the error `EINTR`; otherwise as [`submit`](Self::submit).
    ///
    /// With [`IoPoll`] and without [`SqPoll`] the kernel does not sleep but looks for completions, and does not look at `timeout`: it
    /// can return with none, at once if nothing is in flight, or later than that.
    pub fn submit_and_wait(&self, wait: Wait, timeout: Duration) -> io::Result<()> {
        self.handle.shared.core.borrow_mut().sleep(wait, timeout, true)
    }

    /// Sleep like [`submit_and_wait`](Self::submit_and_wait), but leave the queued entries where they are. For when the kernel just
    /// refused them: this sleeps all the same, and in the kernel, so that a completion ends it.
    pub fn wait(&self, wait: Wait, timeout: Duration) -> io::Result<()> {
        self.handle.shared.core.borrow_mut().sleep(wait, timeout, false)
    }

    /// Take every completion off the queue and put what it leaves to do in the [`WorkQueue`]. Returns how many there were.
    pub fn reap(&self) -> usize {
        self.handle.shared.reap()
    }

    /// How many completions are there to take.
    #[inline]
    pub fn completions(&self) -> usize {
        let mut core = self.handle.shared.core.borrow_mut();
        let Ok(uring) = core.uring() else { return 0 };
        uring.completion().len()
    }

    /// Take the oldest completion off the queue and return what it leaves to do, which spares the way through the [`WorkQueue`].
    /// Work that is still in there from a [`reap`](Self::reap) is older.
    #[inline]
    pub fn reap_one(&self) -> Reaped {
        self.handle.shared.core.borrow_mut().reap_one()
    }

    /// Start nothing new from now on, and ask the kernel to cancel what is in flight. Returns how many operations and owners it
    /// is not done with: wait, reap and call this again until there are none.
    pub fn shut_down(&self) -> usize {
        let shared = &self.handle.shared;
        let (left, cancel) = {
            let mut core = shared.core.borrow_mut();
            core.closing = true;
            core.slots.in_flight()
        };
        for token in cancel {
            // Where one finds no room the others do not either. They stay unmarked, for the next call.
            if shared.cancel(token).is_err() {
                break;
            }
            shared.core.borrow_mut().slots.mark_cancelled(token);
        }
        left
    }

    /// Ask the kernel again to cancel what `id` names, which came from [`WorkQueue::cancel_later`] or [`Reaped::Cancel`]. If that ended
    /// meanwhile, this does nothing. On an error there was no room for it.
    pub fn cancel_again(&self, id: u64) -> io::Result<()> {
        self.handle.shared.cancel(Token(id))
    }

    /// Close the ring, as dropping it does. Returns how many operations and owners the kernel was not done with. If there are any, it can
    /// still use what they work on for a while: also buffers that were registered with the ring, or handed over for it to pick from.
    /// Those must not be freed then.
    ///
    /// Who waited for one of them hears of the end only through the [`WorkQueue`], which gets a piece of work for each ([`Work::Lost`],
    /// [`Work::Close`]): a task to wake, an owner or an inbox to tell. An operation that was in flight never ends all the same.
    ///
    /// [`Work::Lost`]: gk_ring_contracts::work::Work::Lost
    /// [`Work::Close`]: gk_ring_contracts::work::Work::Close
    pub fn close(&self) -> usize {
        let shared = &self.handle.shared;
        let (uring, left, work) = {
            let mut core = shared.core.borrow_mut();
            (core.uring.take(), core.slots.in_flight().0, core.slots.close())
        };
        shared.fd.set(-1);
        drop(uring);
        // Once it is closed: who is woken or told finds that out.
        for piece in work {
            shared.queue.push(piece);
        }
        left
    }
}

impl Steps for Ring {
    fn room(&self) -> usize {
        self.handle.shared.room()
    }

    fn submit(&self) -> io::Result<()> {
        self.handle.shared.submit()
    }

    fn wait_for_room(&self) -> io::Result<()> {
        self.handle.shared.wait_for_room()
    }

    fn reap(&self) -> usize {
        self.handle.shared.reap()
    }
}

impl Drop for Ring {
    fn drop(&mut self) {
        self.close();
    }
}

impl Deref for Ring {
    type Target = Handle;

    fn deref(&self) -> &Handle {
        &self.handle
    }
}

impl AsRawFd for Ring {
    fn as_raw_fd(&self) -> RawFd {
        self.handle.as_raw_fd()
    }
}

impl fmt::Debug for Ring {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ring").field("fd", &self.as_raw_fd()).finish_non_exhaustive()
    }
}
