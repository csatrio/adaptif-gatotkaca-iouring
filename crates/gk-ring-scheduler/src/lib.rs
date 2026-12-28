//! The scheduler of a ring: it decides when a [`Ring`] of [`gk_ring_core`] enters the kernel, how long it sleeps, and does what
//! completions leave to do, in the order they came. There is no executor: tasks are woken, not run.
//!
//! # Example
//!
//! ```
//! use std::{pin::pin, sync::{Arc, atomic::{AtomicBool, Ordering}}, task::{Context, Poll, Wake, Waker}};
//! use gk_ring_core::fs;
//! use gk_ring_scheduler::Scheduler;
//!
//! /// Says that the task can go on.
//! struct Ready(AtomicBool);
//!
//! impl Wake for Ready {
//!     fn wake(self: Arc<Self>) {
//!         self.0.store(true, Ordering::Release);
//!     }
//! }
//!
//! let ring = Scheduler::new(64)?;
//! let mut task = pin!(async {
//!     let file = fs::open(&ring, "Cargo.toml", &fs::OpenOptions::new().read(true)).await?;
//!     let (result, buf) = fs::read_at(&ring, &file, Vec::with_capacity(9), 0).await;
//!     result.map(|_| buf)
//! });
//!
//! // The smallest executor: poll the task when it is woken, else let the ring wait.
//! let ready = Arc::new(Ready(AtomicBool::new(true)));
//! let waker = Waker::from(ready.clone());
//! let text = loop {
//!     if !ready.0.swap(false, Ordering::Acquire) {
//!         ring.park()?;
//!     } else if let Poll::Ready(text) = task.as_mut().poll(&mut Context::from_waker(&waker)) {
//!         break text?;
//!     }
//! };
//! assert_eq!(text, b"[package]");
//! # Ok::<(), std::io::Error>(())
//! ```

mod extension;

use std::{
    cell::RefCell,
    collections::VecDeque,
    fmt, io,
    ops::Deref,
    rc::Rc,
    time::{Duration, Instant},
};

pub use extension::Extension;
pub use gk_ring_contracts::builder::{GkRingBuilder, TaskRun};
use gk_ring_contracts::work::{Wait, Work, WorkQueue};
use gk_ring_core::ring::{Handle, Ring};

/// What the reaped completions leave to do, in the order they came.
#[derive(Default)]
struct Pending(RefCell<VecDeque<Work>>);

impl WorkQueue for Pending {
    fn push(&self, work: Work) {
        self.0.borrow_mut().push_back(work);
    }
}

impl Pending {
    fn is_empty(&self) -> bool {
        self.0.borrow().is_empty()
    }
}

/// A ring and what drives it. It derefs to the [`Handle`] that starts operations.
///
/// Whoever owns it runs the loop: poll the tasks that are ready, then [`submit`](Self::submit) if some are still ready,
/// else [`park`](Self::park). Tasks are woken from inside these calls.
///
/// Dropping it cancels what is in flight and waits for the kernel to finish, for as long as
/// the setting [`shutdown_wait`](GkRingBuilder#structfield.shutdown_wait) says. Tasks that wait are woken
/// and find the result. Memory the kernel might still use after that is leaked.
pub struct Scheduler<X: Extension = ()> {
    /// Closes itself when dropped, also after a panic in `Drop::drop`.
    ring: Ring,
    pending: Rc<Pending>,
    settings: GkRingBuilder,
    /// Dropped after the ring, so it can own memory registered with it.
    extension: X,
}

impl Scheduler {
    /// A ring with room for `entries` entries between two submits, and every other setting at its default.
    pub fn new(entries: u32) -> io::Result<Self> {
        Self::build(&GkRingBuilder::new().entries(entries), ())
    }
}

impl<X: Extension> Scheduler<X> {
    /// Build a ring and drive it with an extension; `()` is none.
    pub fn build(settings: &GkRingBuilder, extension: X) -> io::Result<Self> {
        let pending = Rc::new(Pending::default());
        let this = Self { ring: Ring::build(settings, pending.clone())?, pending, settings: settings.clone(), extension };
        this.extension.attached(&this.ring)?;
        Ok(this)
    }

    /// The extension.
    pub fn extension(&self) -> &X {
        &self.extension
    }

    /// Submit what is queued and deliver the completions that are there. Never waits. Enters the kernel only if there is
    /// a reason to.
    pub fn submit(&self) -> io::Result<()> {
        self.extension.before_enter(&self.ring);
        self.submit_queued()
    }

    fn submit_queued(&self) -> io::Result<()> {
        let result = if self.ring.needs_submit() { self.ring.submit() } else { Ok(()) };
        self.ring.reap();
        self.deliver();
        self.extension.after_reap(&self.ring);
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
        let may_sleep = self.pending.is_empty() && self.extension.before_sleep(&self.ring);
        self.extension.before_enter(&self.ring);
        if !may_sleep {
            return self.submit_queued();
        }
        let wait = self.extension.wait(self.settings.wait);
        // Starting something in these hooks can have reaped completions.
        if !self.pending.is_empty() {
            return self.submit_queued();
        }
        let mut result = self.ring.submit_and_wait(wait, timeout);
        self.extension.after_wait(&self.ring);
        let reaped = self.ring.reap();
        if reaped > 0 && matches!(&result, Err(error) if is_out_of_room(error)) {
            // There is room again: the next call submits the rest.
            result = Ok(());
        }
        self.deliver();
        self.extension.after_reap(&self.ring);
        result
    }

    /// Do what the reaped completions left to do. Each piece is taken out before it runs, so what it starts is free to use
    /// the ring, and a panic in one leaves the others for the next call.
    fn deliver(&self) {
        // Only what is there now, so that work which makes more work cannot keep the loop here.
        let count = self.pending.0.borrow().len();
        for _ in 0..count {
            let Some(work) = self.pending.0.borrow_mut().pop_front() else { return };
            work.run(|waker, res| self.extension.wake(waker, res));
        }
    }

    /// Cancel what is in flight and wait for the kernel to be done with it.
    fn drain(&self) {
        let GkRingBuilder { shutdown_wait, shutdown_poll, shutdown_error_pause, .. } = self.settings;
        let start = Instant::now();
        loop {
            let left = self.ring.shut_down();
            // Not a point in time to end at: `Duration::MAX` from now is none.
            let time_left = shutdown_wait.saturating_sub(start.elapsed());
            let finished = left == 0 || time_left.is_zero();
            if finished {
                // Messages to an inbox count as nothing in flight: this lets those that were sent come in. If it fails, they
                // are lost with the ring.
                let _ = self.ring.submit();
            } else if self.ring.submit_and_wait(Wait::default(), Some(shutdown_poll.min(time_left))).is_err() {
                // Not to spin on an error that stays.
                std::thread::sleep(shutdown_error_pause.min(time_left));
            }
            self.ring.reap();
            self.deliver();
            if finished {
                return;
            }
        }
    }
}

/// Whether the kernel took nothing for want of memory (`EAGAIN`) or of room for completions (`EBUSY`).
fn is_out_of_room(error: &io::Error) -> bool {
    matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::ResourceBusy)
}

impl<X: Extension> Drop for Scheduler<X> {
    fn drop(&mut self) {
        self.extension.shutdown(&self.ring);
        self.drain();
        self.ring.close();
        // Nothing can be added any more.
        while !self.pending.is_empty() {
            self.deliver();
        }
    }
}

impl<X: Extension> Deref for Scheduler<X> {
    type Target = Handle;

    fn deref(&self) -> &Handle {
        &self.ring
    }
}

impl<X: Extension> fmt::Debug for Scheduler<X> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scheduler").field("ring", &self.ring).finish_non_exhaustive()
    }
}
