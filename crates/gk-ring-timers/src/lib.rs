//! Waiting for a time: [`sleep`], and [`timeout`] for a limit on something else.
//!
//! The first argument says who keeps the timer. That is a choice to make each time:
//!
//! | | the ring: its `Handle` | a [`GlobalTimer`] |
//! |---|---|---|
//! | for | limits of what one ring does | a deadline that holds for tasks on several threads |
//! | driven by | the ring itself, when it sleeps and wakes | a thread of its own |
//! | registering one | no lock and no system call | a lock, and a system call if it is the next of all to be due |
//! | when it is due | the task is woken on its own thread | it is woken from the thread of the timer |
//! | works | on the thread of the ring, while that is driven | on every thread, with any executor |
//!
//! Prefer the ring. The sockets of `gk_ring_streams::net` keep their time limits there.
//!
//! ```
//! # #[path = "../../gk-ring-core/tests/common/mod.rs"] mod common;
//! use std::{io, time::Duration};
//! use gk_ring_core::ring::Handle;
//! use gk_ring_timers::{Deadline, GlobalTimer, sleep, timeout, timeout_at};
//!
//! /// Every ring that works on it has the same deadline.
//! async fn work(ring: &Handle, global: &GlobalTimer, end: Deadline) -> io::Result<()> {
//!     timeout_at(global, end, async {
//!         // This one is about this ring only.
//!         sleep(ring, Duration::from_millis(2)).await?;
//!         let too_long = sleep(ring, Duration::from_secs(60));
//!         assert!(timeout(ring, Duration::from_millis(2), too_long).await.is_err_and(|error| error.kind() == io::ErrorKind::TimedOut));
//!         Ok(())
//!     })
//!     .await?
//! }
//! # let ring = gk_ring_scheduler::Scheduler::new(8)?;
//! # common::block_on(&ring, work(&ring, &GlobalTimer::new()?, Deadline::after(Duration::from_secs(60))))?;
//! # Ok::<(), std::io::Error>(())
//! ```
//!
//! No timer is early. Each is late by up to a tick, the setting `timer_tick`, and by as long as the thread that has to notice it is busy.

mod global;
mod poller;

use std::{
    fmt, io,
    pin::Pin,
    task::{Context, Poll, ready},
    time::Duration,
};

pub use gk_ring_contracts::timer::{Deadline, Timers};
use gk_ring_contracts::{errors::RingError, timer::Timer};

pub use self::global::GlobalTimer;

/// Wait for `time`, from now on: `Duration::MAX` is for ever.
pub fn sleep<T: Timers + Clone>(timers: &T, time: Duration) -> Sleep<T> {
    sleep_until(timers, Deadline::after(time))
}

/// Wait until `end`, a [`Deadline`] or an `Instant`.
pub fn sleep_until<T: Timers + Clone>(timers: &T, end: impl Into<Deadline>) -> Sleep<T> {
    Sleep { timers: timers.clone(), timer: Timer::New, end: end.into() }
}

/// Run `future`, but not for longer than `limit`, from now on. See [`timeout_at`].
pub fn timeout<T: Timers + Clone, F: Future>(timers: &T, limit: Duration, future: F) -> Timeout<T, F> {
    timeout_at(timers, Deadline::after(limit), future)
}

/// Run `future`, but not beyond `end`. Then the result is an error of the kind `TimedOut`, and `future` is dropped with this one.
///
/// So what it was doing is lost: of an operation of a ring that is the buffer, and what was received or accepted just then. A socket of
/// `gk_ring_streams::net` has `set_read_timeout` and `set_write_timeout`, which lose nothing.
pub fn timeout_at<T: Timers + Clone, F: Future>(timers: &T, end: impl Into<Deadline>, future: F) -> Timeout<T, F> {
    Timeout { sleep: sleep_until(timers, end), future }
}

/// Ends when its time has come. Its timer is registered when it is first polled, and taken back when it is dropped.
///
/// The result is an error if nobody drives the timers: `Unsupported` if a ring has none, and `NotConnected` once it is closed. With a
/// [`GlobalTimer`] there is none.
#[must_use = "it waits only while it is polled"]
pub struct Sleep<T: Timers> {
    timers: T,
    timer: Timer,
    end: Deadline,
}

impl<T: Timers> Sleep<T> {
    /// Until when it waits.
    pub fn deadline(&self) -> Deadline {
        self.end
    }

    /// Wait until `end` instead. To a later time this costs next to nothing: the way to have a limit that begins anew each time something
    /// happens.
    ///
    /// If it was polled and waits, its task is woken at the new time. Otherwise, also if it ended before, it has to be polled for that.
    pub fn reset(&mut self, end: impl Into<Deadline>) {
        self.end = end.into();
        self.timers.move_timer(&mut self.timer, self.end);
    }
}

impl<T: Timers + Unpin> Future for Sleep<T> {
    type Output = io::Result<()>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let Self { timers, timer, end } = &mut *self;
        timers.poll_timer(timer, *end, cx.waker()).map_err(io::Error::from)
    }
}

impl<T: Timers> Drop for Sleep<T> {
    fn drop(&mut self) {
        if let timer @ Timer::Number(_) = std::mem::take(&mut self.timer) {
            self.timers.drop_timer(timer);
        }
    }
}

impl<T: Timers> fmt::Debug for Sleep<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sleep").field("deadline", &self.end).finish_non_exhaustive()
    }
}

/// A future with a limit of time, from [`timeout`].
#[must_use = "it runs only while it is polled"]
pub struct Timeout<T: Timers, F> {
    sleep: Sleep<T>,
    future: F,
}

impl<T: Timers + Unpin, F: Future> Future for Timeout<T, F> {
    type Output = io::Result<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: `future` is not moved: it is pinned again at once, and dropped where it is. `sleep` can move.
        let (sleep, future) = unsafe {
            let this = self.get_unchecked_mut();
            (&mut this.sleep, Pin::new_unchecked(&mut this.future))
        };
        // The future first: what is done counts, also if the time is over as well.
        if let Poll::Ready(output) = future.poll(cx) {
            return Poll::Ready(Ok(output));
        }
        Poll::Ready(Err(match ready!(Pin::new(sleep).poll(cx)) {
            Ok(()) => RingError::TimedOut.into(),
            Err(error) => error,
        }))
    }
}

impl<T: Timers, F> fmt::Debug for Timeout<T, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Timeout").field("deadline", &self.sleep.end).finish_non_exhaustive()
    }
}
