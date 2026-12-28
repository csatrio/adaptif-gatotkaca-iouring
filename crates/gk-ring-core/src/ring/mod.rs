//! The ring, and the hooks that operations and advanced features plug into.
//!
//! | To add | Use |
//! |---|---|
//! | an operation with one entry and one result | [`Operation`], [`Handle::start`] |
//! | multishot operations, zero-copy sends, linked chains | [`Completions`], [`Handle::start_entries`] |
//! | registered buffers and files, buffer rings | [`Handle::with_submitter`], [`AsTarget`] |
//! | messages from other rings | [`Handle::open_inbox`] |
//! | a scheduler: when to enter, try again, wait and do the work of completions | [`WorkQueue`], the methods of [`Ring`] |

mod fd;
mod op;
mod slots;

use std::{
    cell::{Cell, RefCell, RefMut},
    fmt, io,
    ops::Deref,
    os::fd::{AsRawFd, RawFd},
    rc::Rc,
    time::Duration,
};

pub use gk_ring_contracts::{
    builder::{GkRingBuilder, TaskRun},
    completion::{Completion, Completions, Ends},
    target::{AsTarget, Target},
    work::{Steps, Wait, Work, WorkQueue},
};
use io_uring::{
    IoUring, Submitter, opcode,
    squeue::Entry,
    types::{SubmitArgs, Timespec},
};

#[cfg(any(feature = "fs", feature = "net"))]
pub(crate) use self::fd::opened;
use self::slots::{IGNORED, MAX_ENTRIES, Slots, Vacant, entry_user_data};
pub use self::{
    fd::{Close, SharedFd},
    op::{Op, Operation},
    slots::Token,
};

/// What the ring and its handles share.
struct Shared {
    /// Never borrowed while code of a caller runs, except in [`Handle::with_submitter`].
    core: RefCell<Core>,
    /// Takes what the reaped completions leave to do, in the order they came, and is asked for room in a full queue.
    queue: Rc<dyn WorkQueue>,
    /// -1 once the ring is closed.
    fd: Cell<RawFd>,
    settings: GkRingBuilder,
}

struct Core {
    // OPTION: closing the ring takes it away, while handles that outlive the ring still share this state.
    uring: Option<IoUring>,
    /// The ring is shut down: nothing new is started.
    closing: bool,
    slots: Slots,
}

fn closed() -> io::Error {
    io::Error::other("the io_uring ring was dropped")
}

/// The submission queue has no room.
fn busy() -> io::Error {
    io::Error::from_raw_os_error(libc::EBUSY)
}

impl Core {
    fn uring(&mut self) -> io::Result<&mut IoUring> {
        self.uring.as_mut().ok_or_else(closed)
    }

    /// Take every completion off the queue. Runs none of the work: that goes to `queue`.
    fn reap(&mut self, queue: &dyn WorkQueue) -> usize {
        let Some(uring) = &mut self.uring else { return 0 };
        let mut count = 0;
        for cqe in uring.completion() {
            count += 1;
            self.slots.complete(cqe.user_data(), cqe.result(), cqe.flags(), |work| queue.push(work));
        }
        count
    }

    /// Queue `entries` back to back, for the slot that is handed out: the caller fills it at once. All or none: `EBUSY` if they do
    /// not fit.
    ///
    /// # Safety
    /// As for [`Handle::start_entries`].
    unsafe fn queue<const N: usize>(&mut self, entries: &mut [Entry; N]) -> io::Result<Vacant<'_>> {
        let uring = match &mut self.uring {
            Some(uring) if !self.closing => uring,
            _ => return Err(closed()),
        };
        let vacant = self.slots.vacant()?;
        let token = vacant.token();
        for (number, entry) in entries.iter_mut().enumerate() {
            entry.set_user_data(entry_user_data(token, number));
        }
        // SAFETY: the caller's promise.
        unsafe { uring.submission().push_multiple(entries) }.map_err(|_| busy())?;
        Ok(vacant)
    }

    fn cancel(&mut self, token: Token) -> io::Result<()> {
        for entry in 0..self.slots.cancel_count(token) {
            // The answer is of no use: the cancelled entry has its own completion.
            let cancel = opcode::AsyncCancel::new(entry_user_data(token, entry.into())).build().user_data(IGNORED);
            // SAFETY: a cancel points to no memory.
            unsafe { self.uring()?.submission().push(&cancel) }.map_err(|_| busy())?;
        }
        Ok(())
    }

    /// Sleep until the completions `wait` asks for are there or `timeout` is over. A signal is the error `EINTR`.
    fn sleep(&mut self, wait: Wait, timeout: Duration) -> io::Result<()> {
        // The kernel counts the seconds with a sign: it would take more than that for a time that is over.
        let limited = i64::try_from(timeout.as_secs()).is_ok();
        let timeout = Timespec::from(timeout);
        let mut args = SubmitArgs::new();
        if !wait.at_most.is_zero() {
            // UNWRAP: does not panic. More microseconds than the kernel can be told (71 minutes) become the most it can.
            args = args.min_wait_usec(u32::try_from(wait.at_most.as_micros()).unwrap_or(u32::MAX).max(1));
        }
        if limited {
            args = args.timespec(&timeout);
        }
        match self.uring()?.submitter().submit_with_args(wait.completions.max(1) as usize, &args) {
            // The time the caller gave.
            Err(error) if error.raw_os_error() == Some(libc::ETIME) => Ok(()),
            result => result.map(drop),
        }
    }
}

impl Shared {
    /// The state, with room for `entries` more in the submission queue. What does not fit after the scheduler was asked for room is
    /// refused by [`Core::queue`].
    #[inline]
    fn with_room(&self, entries: usize) -> io::Result<RefMut<'_, Core>> {
        let mut core = self.core.borrow_mut();
        let queue = core.uring()?.submission();
        let (room, capacity) = (queue.capacity() - queue.len(), queue.capacity());
        drop(queue);
        if entries <= room {
            return Ok(core);
        }
        drop(core);
        self.ask_for_room(entries, capacity)?;
        Ok(self.core.borrow_mut())
    }

    /// Ask the scheduler for room, once.
    #[cold]
    fn ask_for_room(&self, entries: usize, capacity: usize) -> io::Result<()> {
        if entries > capacity {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "more entries than the submission queue holds"));
        }
        self.queue.make_room(self, entries)
    }

    fn start_operation(&self, entry: Entry, cancellable: bool) -> io::Result<Token> {
        let mut core = self.with_room(1)?;
        // SAFETY: `Operation` is unsafe to implement: the pointers are valid while the operation lives. It lives in the
        // `Op`, then in the slot, and is leaked if neither can wait for the kernel.
        let vacant = unsafe { core.queue(&mut [entry]) }?;
        Ok(vacant.operation(cancellable))
    }

    fn cancel(&self, token: Token) -> io::Result<()> {
        let entries = self.core.borrow_mut().slots.cancel_count(token);
        if entries == 0 {
            return Ok(());
        }
        // Making room can have reaped its completion: the core counts anew.
        self.with_room(entries.into())?.cancel(token)
    }
}

impl Steps for Shared {
    fn room(&self) -> usize {
        let mut core = self.core.borrow_mut();
        let Ok(uring) = core.uring() else { return 0 };
        let queue = uring.submission();
        queue.capacity() - queue.len()
    }

    fn submit(&self) -> io::Result<()> {
        self.core.borrow_mut().uring()?.submit().map(drop)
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
    /// room ([`WorkQueue::make_room`]).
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
    /// set here. `owner` is kept until the last completion that `ends` tells of. On an error nothing was started.
    ///
    /// # Safety
    /// - Every pointer in the entries must stay valid until the last completion, for as long as `owner` lives, also if it
    ///   is leaked.
    /// - The files the entries name must stay open that long.
    /// - `ends` must be true of the entries. If the ring took an earlier completion for the last one, it would let go of
    ///   `owner` too early.
    pub unsafe fn start_entries<const N: usize>(
        &self,
        mut entries: [Entry; N],
        ends: Ends,
        owner: Rc<dyn Completions>,
    ) -> io::Result<Token> {
        const { assert!(N > 0 && N <= MAX_ENTRIES, "between 1 and 127 entries can be started together") };
        let mut core = self.shared.with_room(N)?;
        // SAFETY: the caller's promise; the slot keeps the owner until the last completion. On an error the owner is dropped after
        // `core`, as a parameter is.
        let vacant = unsafe { core.queue(&mut entries) }?;
        Ok(vacant.owned(owner, N as u8, ends))
    }

    /// Ask the kernel to stop what `token` names. Its last completion still comes, often with `ECANCELED`.
    pub fn cancel(&self, token: Token) -> io::Result<()> {
        self.shared.cancel(token)
    }

    /// Open an address for completions that no entry of this ring causes, such as messages of other rings
    /// (`IORING_OP_MSG_RING`) with the token's [`user_data`](Token::user_data).
    pub fn open_inbox(&self, owner: Rc<dyn Completions>) -> io::Result<Token> {
        let mut core = self.shared.core.borrow_mut();
        if core.closing || core.uring.is_none() {
            return Err(closed());
        }
        Ok(core.slots.vacant()?.inbox(owner))
    }

    /// Close an inbox and let go of its owner. What still arrives for it is ignored.
    pub fn close_inbox(&self, token: Token) {
        let closed = self.shared.core.borrow_mut().slots.close_inbox(token);
        drop(closed);
    }

    /// What the ring was built with. An operation of another crate can read it, as those of `fs` and `net` do.
    pub fn settings(&self) -> &GkRingBuilder {
        &self.shared.settings
    }

    /// Call the kernel interface of the ring, to register buffers, files or buffer rings.
    ///
    /// # Panics
    /// If `f` uses the ring in any other way than through its argument.
    pub fn with_submitter<R>(&self, f: impl FnOnce(&Submitter<'_>) -> R) -> io::Result<R> {
        let core = self.shared.core.borrow();
        let uring = core.uring.as_ref().ok_or_else(closed)?;
        Ok(f(&uring.submitter()))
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
/// [`submit_and_wait`](Self::submit_and_wait), then [`reap`](Self::reap), then the work in the [`WorkQueue`].
///
/// Dropping it closes it at once. Memory the kernel might still use is leaked, and an operation in flight never ends: call
/// [`shut_down`](Self::shut_down) first, until nothing is left.
pub struct Ring {
    handle: Handle,
}

impl Ring {
    /// Build a ring. It belongs to this thread. What completions leave to do goes to `queue`.
    pub fn build(settings: &GkRingBuilder, queue: Rc<dyn WorkQueue>) -> io::Result<Self> {
        let slots = Slots::new(settings.max_in_flight)?;
        let mut builder = IoUring::builder();
        // Not a setting: a ring cannot leave its thread.
        builder.setup_single_issuer();
        // Nor this: entries are always submitted in order, so the kernel need not look up which is next.
        builder.setup_no_sqarray();
        // `needs_submit` reads the flag that `setup_taskrun_flag` asks for.
        match settings.task_run {
            TaskRun::Deferred => {
                builder.setup_defer_taskrun().setup_taskrun_flag();
            }
            TaskRun::Cooperative => {
                builder.setup_coop_taskrun().setup_taskrun_flag();
            }
            TaskRun::Immediate => {}
        }
        if settings.submit_all {
            builder.setup_submit_all();
        }
        builder.setup_cqsize(settings.completions);
        let uring = builder.build(settings.entries)?;
        let params = uring.params();
        let needed = [
            params.is_feature_nodrop(),
            params.is_feature_submit_stable(),
            params.is_feature_ext_arg(),
            params.is_feature_skip_cqe_on_success(),
            params.is_feature_min_timeout(),
        ];
        if needed.contains(&false) {
            return Err(io::Error::new(io::ErrorKind::Unsupported, "this kernel's io_uring is too old: Linux 6.13 or newer is needed"));
        }
        let fd = Cell::new(uring.as_raw_fd());
        let core = RefCell::new(Core { uring: Some(uring), closing: false, slots });
        Ok(Self { handle: Handle { shared: Rc::new(Shared { core, queue, fd, settings: settings.clone() }) } })
    }

    /// Whether there is a reason to enter the kernel: entries are queued, or it holds completions back.
    pub fn needs_submit(&self) -> bool {
        let mut core = self.handle.shared.core.borrow_mut();
        let Ok(uring) = core.uring() else { return false };
        let queue = uring.submission();
        !queue.is_empty() || queue.taskrun() || queue.cq_overflow()
    }

    /// Hand the queued entries to the kernel, once and without waiting. On an error those it did not take stay queued: after
    /// `EBUSY` or `EAGAIN` there can be room for them once completions were reaped, and after `EINTR` at once.
    pub fn submit(&self) -> io::Result<()> {
        self.handle.shared.submit()
    }

    /// Hand the queued entries to the kernel and sleep: until the completions `wait` asks for are there, or `timeout` is
    /// over, which is no error. `Duration::MAX` is no limit. A signal is the error `EINTR`; otherwise as [`submit`](Self::submit).
    pub fn submit_and_wait(&self, wait: Wait, timeout: Duration) -> io::Result<()> {
        self.handle.shared.core.borrow_mut().sleep(wait, timeout)
    }

    /// Take every completion off the queue and put what it leaves to do in the [`WorkQueue`]. Returns how many there were.
    pub fn reap(&self) -> usize {
        self.handle.shared.reap()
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

    /// Close the ring, as dropping it does.
    pub fn close(&self) {
        let shared = &self.handle.shared;
        let (uring, let_go) = {
            let mut core = shared.core.borrow_mut();
            (core.uring.take(), core.slots.close())
        };
        shared.fd.set(-1);
        drop(uring);
        drop(let_go);
    }
}

impl Steps for Ring {
    fn room(&self) -> usize {
        self.handle.shared.room()
    }

    fn submit(&self) -> io::Result<()> {
        self.handle.shared.submit()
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
