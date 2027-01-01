//! What the ring and its handles share: the core state, the queue of work, and the steps the scheduler takes.

use std::{
    cell::{Cell, RefCell},
    io, mem,
    os::fd::RawFd,
    rc::Rc,
    time::Duration,
};

use gatotkaca_iouring_contracts::{
    builder::GkRingBuilder,
    errors::{self, RingError},
    work::{Missed, Reaped, Steps, Wait, WorkQueue},
};
use io_uring::{
    EnterFlags, opcode,
    squeue::{Entry, SubmissionQueue},
    types::{SubmitArgs, Timespec},
};

use super::slots::{Slots, Token, Vacant, cancel_user_data, entry_user_data};
use super::uring::Uring;

// The contracts know the numbers of Linux without `libc`.
const _: () = assert!(errors::EBUSY == libc::EBUSY && errors::EAFNOSUPPORT == libc::EAFNOSUPPORT);
const _: () = assert!(errors::EAGAIN == libc::EAGAIN && errors::ECANCELED == libc::ECANCELED);

/// What the ring and its handles share.
pub(super) struct Shared {
    /// Never borrowed while code of a caller runs, except in [`Handle::with_submitter`](super::Handle::with_submitter).
    pub(super) core: RefCell<Core>,
    /// Takes what the reaped completions leave to do, in the order they came, and is asked for room in a full queue.
    pub(super) queue: Rc<dyn WorkQueue>,
    /// Operations wait in line for a slot, or did: only the scheduler knows. While false, starting one asks nobody.
    pub(super) line: Cell<bool>,
    /// -1 once the ring is closed.
    pub(super) fd: Cell<RawFd>,
    pub(super) settings: GkRingBuilder,
}

pub(super) struct Core {
    // OPTION: closing the ring takes it away, while handles that outlive the ring still share this state.
    pub(super) uring: Option<Uring>,
    /// The ring is shut down: nothing new is started.
    pub(super) closing: bool,
    pub(super) slots: Slots,
}

impl Core {
    pub(super) fn uring(&mut self) -> Result<&mut Uring, RingError> {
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
    pub(super) fn reap_one(&mut self) -> Reaped {
        let Some(uring) = &mut self.uring else { return Reaped::Empty };
        match uring.completion().next() {
            Some(cqe) => self.slots.complete(cqe.user_data(), cqe.result(), cqe.flags()),
            None => Reaped::Empty,
        }
    }

    /// Queue `entries` back to back, for the slot that is handed out: the caller fills it at once. All or none.
    ///
    /// # Safety
    /// As for [`Handle::start_entries`](super::Handle::start_entries).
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
    /// As for [`Handle::start_for_inbox`](super::Handle::start_for_inbox).
    pub(super) unsafe fn queue_for_inbox(&mut self, token: Token, entry: &Entry) -> Result<(), RingError> {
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
    pub(super) fn sleep(&mut self, wait: Wait, timeout: Duration, submit: bool) -> io::Result<()> {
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
    /// As for [`Handle::start_entries`](super::Handle::start_entries); what the entries need lives in the slot or in the [`Op`](super::Op).
    #[inline]
    pub(super) unsafe fn start<const N: usize>(&self, entries: &[Entry; N], fill: impl FnOnce(Vacant<'_>) -> Token) -> io::Result<Token> {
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
    pub(super) fn start_operation(&self, entry: &Entry, cancellable: bool) -> io::Result<Token> {
        // SAFETY: `Operation` is unsafe to implement: the pointers are valid while the operation lives. It lives in the
        // `Op`, then in the slot, and is leaked if neither can wait for the kernel.
        unsafe { self.start(std::array::from_ref(entry), |vacant| vacant.operation(cancellable)) }
    }

    /// Whether operations wait in line for a slot.
    #[cold]
    pub(super) fn has_line(&self) -> bool {
        let waits = self.line.get() && self.queue.has_line();
        self.line.set(waits);
        waits
    }

    /// Whether nothing but a slot is missing to start something.
    pub(super) fn lacks_slot(&self) -> bool {
        let core = self.core.borrow();
        core.uring.is_some() && !core.closing && core.slots.free(1) == 0
    }

    pub(super) fn cancel(&self, token: Token) -> io::Result<()> {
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
    pub(super) fn cancel_or_later(&self, token: Token) {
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

/// As the kernel takes the time of [`SqPoll`](gatotkaca_iouring_contracts::builder::SqPoll). Zero would be its own default, a whole second.
pub(super) fn idle_millis(idle: Duration) -> u32 {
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
