//! Waiting for a time: [`sleep`], [`sleep_until`] and the [`Sleep`] future.

use std::{
    fmt, io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use adaptif_gatotkaca_timers::contracts::{Deadline, TimerFuture, Timers};

/// Wait for `time`, from now on: `Duration::MAX` is for ever.
pub fn sleep<T: Timers>(timers: &T, time: Duration) -> Sleep<T> {
    sleep_until(timers, Deadline::after(time))
}

/// Wait until `end`, a [`Deadline`] or an `Instant`.
pub fn sleep_until<T: Timers>(timers: &T, end: impl Into<Deadline>) -> Sleep<T> {
    Sleep { timer: timers.timer(end.into()) }
}

/// Ends when its time has come. Its timer is in the wheel from when it is first polled until it is dropped, and lies in this future: nothing
/// is allocated, and it has to be pinned.
///
/// The result is an error if nobody drives the timers: `Unsupported` if a ring has none, and `NotConnected` once it is closed. With a
/// [`GlobalTimer`](super::GlobalTimer) there is none.
#[must_use = "it waits only while it is polled"]
pub struct Sleep<T: Timers> {
    timer: T::Timer,
}

impl<T: Timers> Sleep<T> {
    fn timer(self: Pin<&mut Self>) -> Pin<&mut T::Timer> {
        // SAFETY: nothing moves the timer out: there is no `Drop` of this type, and it is `Unpin` only if the timer is.
        unsafe { self.map_unchecked_mut(|this| &mut this.timer) }
    }

    /// Until when it waits.
    pub fn deadline(&self) -> Deadline {
        self.timer.deadline()
    }

    /// Wait until `end` instead. To a later time this costs next to nothing: the way to have a limit that begins anew each time something
    /// happens.
    ///
    /// If it was polled and waits, its task is woken at the new time. Otherwise, also if it ended before, it has to be polled for that.
    pub fn reset(self: Pin<&mut Self>, end: impl Into<Deadline>) {
        self.timer().reset(end.into());
    }
}

impl<T: Timers> Future for Sleep<T> {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.timer().poll(cx).map_err(io::Error::from)
    }
}

impl<T: Timers> fmt::Debug for Sleep<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sleep").field("deadline", &self.deadline()).finish_non_exhaustive()
    }
}
