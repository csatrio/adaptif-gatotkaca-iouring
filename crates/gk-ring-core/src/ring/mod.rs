//! The ring, and the hooks that operations and advanced features plug into.
//!
//! | To add | Use |
//! |---|---|
//! | an operation with one entry and one result | [`Operation`], [`Handle::start`] |
//! | multishot operations, zero-copy sends, linked chains | [`Completions`], [`Handle::start_entries`] |
//! | registered buffers and files, buffer rings | [`Handle::with_submitter`], [`AsTarget`] |
//! | messages from other rings | [`Handle::open_inbox`] |
//! | a wake from another thread, another way to wait or to wake | [`Extension`] |

mod fd;
mod hooks;
mod op;
mod slots;

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    fmt, io,
    ops::Deref,
    os::fd::{AsRawFd, RawFd},
    rc::Rc,
    time::{Duration, Instant},
};

pub use gk_ring_contracts::{
    completion::{Completion, Completions, Ends},
    target::{AsTarget, Target},
};
use io_uring::{
    IoUring, Submitter, opcode,
    squeue::Entry,
    types::{SubmitArgs, Timespec},
};

#[cfg(any(feature = "fs", feature = "net"))]
pub(crate) use self::fd::opened;
use self::slots::{IGNORED, MAX_ENTRIES, Slots, Work, entry_user_data};
pub use self::{
    fd::{Close, SharedFd},
    hooks::{Extension, Token, Wait},
    op::{Op, Operation},
};

/// How long dropping a ring waits for the last completions of what it cancelled.
const SHUTDOWN_WAIT: Duration = Duration::from_secs(2);
/// The longest single sleep of that wait.
const SHUTDOWN_POLL: Duration = Duration::from_millis(10);
/// How often a full queue is submitted before starting an operation gives up.
const PUSH_RETRIES: usize = 8;

/// What the ring and its handles share.
struct Shared {
    /// Never borrowed while code of a caller runs, except in [`Handle::with_submitter`].
    core: RefCell<Core>,
    /// -1 once the ring is closed.
    fd: Cell<RawFd>,
}

struct Core {
    /// `None` once the ring is closed.
    uring: Option<IoUring>,
    /// The ring is being dropped: nothing new is started.
    closing: bool,
    slots: Slots,
    /// What the reaped completions leave to do, in the order they came. Done by [`Ring::deliver`].
    pending: VecDeque<Work>,
}

fn closed() -> io::Error {
    io::Error::other("the io_uring ring was dropped")
}

fn is_errno(error: &io::Error, errnos: &[i32]) -> bool {
    error.raw_os_error().is_some_and(|errno| errnos.contains(&errno))
}

impl Core {
    fn uring(&mut self) -> io::Result<&mut IoUring> {
        self.uring.as_mut().ok_or_else(closed)
    }

    /// Take every completion off the queue. Runs no foreign code: what is to be done goes to `pending`.
    fn reap(&mut self) -> usize {
        let Some(uring) = &mut self.uring else { return 0 };
        let mut count = 0;
        for cqe in uring.completion() {
            count += 1;
            self.pending.extend(self.slots.complete(cqe.user_data(), cqe.result(), cqe.flags()));
        }
        count
    }

    /// Hand the queued entries to the kernel, without waiting. If it has no room (`EBUSY`) or memory (`EAGAIN`), reap and
    /// try again, for as long as that brings something.
    fn flush(&mut self) -> io::Result<()> {
        loop {
            match self.uring()?.submit() {
                Err(error) if is_errno(&error, &[libc::EAGAIN, libc::EBUSY]) => {
                    if self.reap() == 0 {
                        return Err(error);
                    }
                }
                // A signal: what was not taken stays queued.
                Err(error) if is_errno(&error, &[libc::EINTR]) => return Ok(()),
                result => return result.map(drop),
            }
        }
    }

    /// Queue `entries` back to back, submitting a full queue first. All or none.
    ///
    /// # Safety
    /// As for [`Handle::start_entries`]; the slot their `user_data` names must exist.
    unsafe fn push(&mut self, entries: &[Entry]) -> io::Result<()> {
        for _ in 0..PUSH_RETRIES {
            let mut queue = self.uring()?.submission();
            // SAFETY: the caller's promise.
            if unsafe { queue.push_multiple(entries) }.is_ok() {
                return Ok(());
            }
            if entries.len() > queue.capacity() {
                return Err(io::Error::new(io::ErrorKind::InvalidInput, "more entries than the submission queue holds"));
            }
            drop(queue);
            self.flush()?;
        }
        Err(io::Error::from_raw_os_error(libc::EBUSY))
    }

    /// Whether something new can be started.
    fn open(&self) -> io::Result<()> {
        if self.closing {
            Err(closed())
        } else if !self.slots.has_room() {
            Err(io::Error::new(io::ErrorKind::OutOfMemory, "too much is in flight on the io_uring ring"))
        } else {
            Ok(())
        }
    }

    fn cancel(&mut self, token: Token) -> io::Result<()> {
        for entry in 0..self.slots.cancel_count(token) {
            // The answer is of no use: the cancelled entry has its own completion.
            let cancel = opcode::AsyncCancel::new(entry_user_data(token, entry.into())).build().user_data(IGNORED);
            // SAFETY: a cancel points to no memory.
            unsafe { self.push(&[cancel]) }?;
        }
        Ok(())
    }

    /// Sleep until `want` completions are there, `timeout` is over or a signal comes.
    fn sleep(&mut self, wait: Wait, timeout: Option<Duration>) -> io::Result<()> {
        let timeout = timeout.map(Timespec::from);
        let mut args = SubmitArgs::new();
        if !wait.at_most.is_zero() {
            args = args.min_wait_usec(u32::try_from(wait.at_most.as_micros()).unwrap_or(u32::MAX).max(1));
        }
        if let Some(timeout) = &timeout {
            args = args.timespec(timeout);
        }
        match self.uring()?.submitter().submit_with_args(wait.completions.max(1) as usize, &args) {
            Err(error) if is_errno(&error, &[libc::ETIME, libc::EINTR]) => Ok(()),
            result => result.map(drop),
        }
    }
}

impl Shared {
    fn start_operation(&self, entry: Entry, cancellable: bool) -> io::Result<Token> {
        let mut core = self.core.borrow_mut();
        core.open()?;
        let token = core.slots.insert_operation(cancellable);
        // SAFETY: `Operation` is unsafe to implement: the pointers are valid while the operation lives. It lives in the
        // `Op`, then in the slot, and is leaked if neither can wait for the kernel.
        let pushed = unsafe { core.push(&[entry.user_data(token.0)]) };
        if let Err(error) = pushed {
            core.slots.withdraw(token);
            return Err(error);
        }
        Ok(token)
    }

    fn cancel(&self, token: Token) -> io::Result<()> {
        self.core.borrow_mut().cancel(token)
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
    /// Start an operation. It reaches the kernel when the ring is next driven, or when the queue is full.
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
        let mut core = self.shared.core.borrow_mut();
        core.open()?;
        let token = core.slots.insert_owned(owner, N as u8, ends);
        for (number, entry) in entries.iter_mut().enumerate() {
            entry.set_user_data(entry_user_data(token, number));
        }
        // SAFETY: the caller's promise; the slot keeps the owner until the last completion.
        let pushed = unsafe { core.push(&entries) };
        if let Err(error) = pushed {
            let owner = core.slots.withdraw(token);
            drop(core);
            drop(owner);
            return Err(error);
        }
        Ok(token)
    }

    /// Ask the kernel to stop what `token` names. Its last completion still comes, often with `ECANCELED`.
    pub fn cancel(&self, token: Token) -> io::Result<()> {
        self.shared.cancel(token)
    }

    /// Open an address for completions that no entry of this ring causes, such as messages of other rings
    /// (`IORING_OP_MSG_RING`) with the token's [`user_data`](Token::user_data).
    pub fn open_inbox(&self, owner: Rc<dyn Completions>) -> io::Result<Token> {
        let mut core = self.shared.core.borrow_mut();
        core.open()?;
        Ok(core.slots.insert_inbox(owner))
    }

    /// Close an inbox and let go of its owner. What still arrives for it is ignored.
    pub fn close_inbox(&self, token: Token) {
        let owner = self.shared.core.borrow_mut().slots.close_inbox(token);
        drop(owner);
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

/// How to build a [`Ring`].
#[derive(Clone, Debug)]
pub struct Builder {
    entries: u32,
    completions: Option<u32>,
}

impl Builder {
    /// The size of the submission queue: how many entries fit between two submits. 1024 unless set.
    pub fn entries(mut self, entries: u32) -> Self {
        self.entries = entries;
        self
    }

    /// The size of the completion queue. Twice the submission queue unless set.
    pub fn completions(mut self, completions: u32) -> Self {
        self.completions = Some(completions);
        self
    }

    /// Build the ring. It belongs to this thread.
    pub fn build(self) -> io::Result<Ring> {
        self.build_with(())
    }

    /// Build the ring with an extension.
    pub fn build_with<X: Extension>(self, extension: X) -> io::Result<Ring<X>> {
        let mut builder = IoUring::builder();
        builder.setup_single_issuer().setup_defer_taskrun().setup_taskrun_flag().setup_submit_all();
        if let Some(completions) = self.completions {
            builder.setup_cqsize(completions);
        }
        let uring = builder.build(self.entries)?;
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
        let core = RefCell::new(Core { uring: Some(uring), closing: false, slots: Slots::default(), pending: VecDeque::new() });
        let ring = Ring { handle: Handle { shared: Rc::new(Shared { core, fd }) }, extension };
        ring.extension.attached(&ring.handle)?;
        Ok(ring)
    }
}

/// An io_uring ring: the side that drives it. It derefs to the [`Handle`] that starts operations.
///
/// Whoever owns it runs the loop: poll the tasks that are ready, then [`submit`](Self::submit) if some are still ready,
/// else [`park`](Self::park). Tasks are woken from inside these calls.
///
/// Dropping it cancels what is in flight and waits up to two seconds for the kernel to finish. Tasks that wait are woken
/// and find the result. Memory the kernel might still use after that is leaked.
pub struct Ring<X: Extension = ()> {
    handle: Handle,
    /// Dropped after `Drop::drop` closed the ring, so it can own memory registered with it.
    extension: X,
}

impl Ring {
    /// A ring with room for `entries` entries between two submits.
    pub fn new(entries: u32) -> io::Result<Self> {
        Self::builder().entries(entries).build()
    }

    /// Choose the sizes or add an extension.
    pub fn builder() -> Builder {
        Builder { entries: 1024, completions: None }
    }
}

impl<X: Extension> Ring<X> {
    /// The extension.
    pub fn extension(&self) -> &X {
        &self.extension
    }

    /// Submit what is queued and deliver the completions that are there. Never waits. Enters the kernel only if there is
    /// a reason to.
    pub fn submit(&self) -> io::Result<()> {
        self.extension.before_enter(&self.handle);
        self.submit_queued()
    }

    fn submit_queued(&self) -> io::Result<()> {
        let result = {
            let mut core = self.handle.shared.core.borrow_mut();
            let queue = core.uring()?.submission();
            let idle = queue.is_empty() && !queue.taskrun() && !queue.cq_overflow();
            drop(queue);
            let result = if idle { Ok(()) } else { core.flush() };
            core.reap();
            result
        };
        self.deliver();
        self.extension.after_reap(&self.handle);
        result
    }

    /// Submit what is queued, sleep until a completion arrives, and deliver what is there. Returns early on a signal.
    ///
    /// With nothing in flight nothing ends the sleep, unless an [`Extension`] arranges for it.
    pub fn park(&self) -> io::Result<()> {
        self.park_for(None)
    }

    /// Like [`park`](Self::park), but sleep at most for `timeout`. That the time is over is not an error.
    pub fn park_timeout(&self, timeout: Duration) -> io::Result<()> {
        self.park_for(Some(timeout))
    }

    fn park_for(&self, timeout: Option<Duration>) -> io::Result<()> {
        let core = &self.handle.shared.core;
        let may_sleep = core.borrow().pending.is_empty() && self.extension.before_sleep(&self.handle);
        self.extension.before_enter(&self.handle);
        if !may_sleep {
            return self.submit_queued();
        }
        // Asked before the state is borrowed: the extension may use the ring.
        let wait = self.extension.wait();
        // Starting something in these hooks can have reaped completions.
        if !core.borrow().pending.is_empty() {
            return self.submit_queued();
        }
        let mut result = core.borrow_mut().sleep(wait, timeout);
        self.extension.after_wait(&self.handle);
        let reaped = core.borrow_mut().reap();
        if reaped > 0 && matches!(&result, Err(error) if is_errno(error, &[libc::EAGAIN, libc::EBUSY])) {
            // There is room again: the next call submits the rest.
            result = Ok(());
        }
        self.deliver();
        self.extension.after_reap(&self.handle);
        result
    }

    /// Do what the reaped completions left to do. Each piece is taken out before it runs, so what it starts is free to use
    /// the ring, and a panic in one leaves the others for the next call.
    fn deliver(&self) {
        // Only what is there now, so that work which makes more work cannot keep the loop here.
        let count = self.handle.shared.core.borrow().pending.len();
        for _ in 0..count {
            let work = self.handle.shared.core.borrow_mut().pending.pop_front();
            match work {
                Some(Work::Wake(waker, res)) => self.extension.wake(waker, res),
                Some(Work::Deliver(owner, completion)) => owner.completed(completion),
                Some(Work::Discard(data, res, flags)) => data.discard(res, flags),
                None => return,
            }
        }
    }

    /// Cancel what is in flight and wait for the kernel to be done with it.
    fn drain(&self) {
        let deadline = Instant::now() + SHUTDOWN_WAIT;
        loop {
            let finished = {
                let mut core = self.handle.shared.core.borrow_mut();
                let (left, cancel) = core.slots.in_flight();
                for token in cancel {
                    if core.cancel(token).is_ok() {
                        core.slots.mark_cancelled(token);
                    }
                }
                let finished = left == 0 || Instant::now() >= deadline;
                if finished {
                    // Messages to an inbox count as nothing in flight: this lets those that were sent come in. If it fails,
                    // they are lost with the ring.
                    let _ = core.flush();
                } else if core.sleep(Wait::default(), Some(SHUTDOWN_POLL)).is_err() {
                    // Not to spin on an error that stays.
                    std::thread::sleep(Duration::from_millis(1));
                }
                core.reap();
                finished
            };
            self.deliver();
            if finished {
                return;
            }
        }
    }
}

/// Closes the ring when dropped, also when a waker or an owner panics while the ring is drained: the table must never free
/// what the kernel may still use, and the extension must outlive the open ring.
struct CloseOnDrop<'a>(&'a Shared);

impl Drop for CloseOnDrop<'_> {
    fn drop(&mut self) {
        let (uring, let_go) = {
            let mut core = self.0.core.borrow_mut();
            (core.uring.take(), core.slots.close())
        };
        self.0.fd.set(-1);
        drop(uring);
        drop(let_go);
    }
}

impl<X: Extension> Drop for Ring<X> {
    fn drop(&mut self) {
        let close = CloseOnDrop(&self.handle.shared);
        self.extension.shutdown(&self.handle);
        self.handle.shared.core.borrow_mut().closing = true;
        self.drain();
        drop(close);
        // Nothing can be added any more.
        while !self.handle.shared.core.borrow().pending.is_empty() {
            self.deliver();
        }
    }
}

impl<X: Extension> Deref for Ring<X> {
    type Target = Handle;

    fn deref(&self) -> &Handle {
        &self.handle
    }
}

impl<X: Extension> AsRawFd for Ring<X> {
    fn as_raw_fd(&self) -> RawFd {
        self.handle.as_raw_fd()
    }
}

impl<X: Extension> fmt::Debug for Ring<X> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ring").field("fd", &self.as_raw_fd()).finish_non_exhaustive()
    }
}
