//! The ring itself: building, driving and closing it.

use std::{
    cell::{Cell, RefCell},
    fmt, io,
    ops::Deref,
    os::fd::{AsRawFd, RawFd},
    rc::Rc,
    time::Duration,
};

use gatotkaca_iouring_contracts::{
    builder::{GkRingBuilder, IoPoll, SqPoll, TaskRun},
    errors::RingError,
    work::{Reaped, Steps, Wait, WorkQueue},
};
use io_uring::IoUring;

use super::Handle;
use super::shared::{Core, Shared, idle_millis};
use super::slots::{Slots, Token};
use super::uring::Uring;

/// An io_uring ring: what drives it. It derefs to the [`Handle`] that starts operations.
///
/// It is the bridge between the kernel and its user, and decides nothing: when to enter the kernel, whether to try again after an
/// error, how long to sleep, when the work of completions is done and how long to wait at the end is for a scheduler, such as
/// that of `gatotkaca-iouring-scheduler`. One round is [`submit`](Self::submit) or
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
    /// [`Work::Lost`]: gatotkaca_iouring_contracts::work::Work::Lost
    /// [`Work::Close`]: gatotkaca_iouring_contracts::work::Work::Close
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
