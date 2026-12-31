//! The timers that a thread of their own keeps: a shared wheel of the crate `adaptif-gatotkaca-timers`, whose lock is the only one.

use std::{
    fmt,
    future::Future,
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

use adaptif_gatotkaca_timers::{
    Timer, TimerHandle, TimerWheel,
    contracts::{Deadline, TimerDrive, TimerError, TimerFuture, Timers},
};
use gk_ring_contracts::builder::GkRingBuilder;
use gk_ring_utils::{GkRingArc, gk_ring_arc, gk_ring_arc_struct};

use crate::poller::Poller;

/// Timers for tasks on every thread, for a deadline that holds for several rings. It has a thread that does nothing else.
///
/// It is made once and handed to every thread that needs it: a clone is another handle of the same timers. There is none that everybody finds by
/// itself. The thread ends when the last handle is gone; each timer is one.
///
/// A task is woken from the thread of the timers. So its waker has to work from there, and to wake a ring that sleeps: with a message
/// to it (`InboxAddress` of `gk-ring-core`), say.
#[derive(Clone)]
pub struct GlobalTimer(GkRingArc<Owner>);

gk_ring_arc_struct! {
    /// What the handles share: gone with the last of them.
    struct Owner {
        wheel: TimerHandle,
        signal: Arc<Signal>,
    }
}

/// What ends the sleep of the thread. It is the waker of who drives the wheel.
struct Signal {
    poller: Poller,
    /// The last handle is gone.
    ended: AtomicBool,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.poller.notify();
    }
}

/// What the thread does, until the last handle is gone. It owns the wheel: if it ends in any other way, who waits is told.
fn run(wheel: TimerWheel, signal: Arc<Signal>) {
    let waker = Waker::from(signal.clone());
    while !signal.ended.load(SeqCst) {
        let next = match wheel.poll_timers(Instant::now(), &waker) {
            Ok(next) => next,
            // Wakers panicked, each of another task, and the thread is for all: it goes on. The hook has reported them.
            Err(_) => wheel.next_wake(),
        };
        let left = next.map_or(Duration::MAX, |next| next.saturating_duration_since(Instant::now()));
        // An error is not to be expected: the same call worked when the poller was made. Then it looks again.
        let _ = signal.poller.wait(first_step(left));
    }
}

/// How long to sleep at once, to be on time after `left`. The kernel allows itself to end a wait of `epoll` later by a thousandth of it, or by
/// 50 µs if that is more. So a long one ends early, by more than that, and the rest is another.
fn first_step(left: Duration) -> Duration {
    /// A thousandth of it is what a short wait is late by.
    const SHORT: Duration = Duration::from_millis(50);
    if left <= SHORT || left == Duration::MAX { left } else { left - left / 256 }
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.signal.ended.store(true, SeqCst);
        self.signal.poller.notify();
    }
}

impl GlobalTimer {
    /// Start the thread, with the default settings.
    pub fn new() -> io::Result<Self> {
        Self::build(&GkRingBuilder::new())
    }

    /// Start the thread. Of the settings it takes [`timer_tick`](GkRingBuilder#structfield.timer_tick).
    pub fn build(settings: &GkRingBuilder) -> io::Result<Self> {
        let wheel = TimerWheel::with_tick(Instant::now(), settings.timer_tick);
        let handle = wheel.handle();
        let signal = Arc::new(Signal { poller: Poller::new()?, ended: AtomicBool::new(false) });
        let thread = signal.clone();
        thread::Builder::new().name("gk-timer".into()).spawn(move || run(wheel, thread))?;
        Ok(Self(gk_ring_arc!(Owner { wheel: handle, signal })))
    }
}

impl Timers for GlobalTimer {
    type Timer = GlobalTimerFuture;

    fn timer(&self, end: Deadline) -> GlobalTimerFuture {
        GlobalTimerFuture { timer: self.0.wheel.timer(end), timers: self.clone() }
    }
}

/// One timer of a [`GlobalTimer`], which it keeps running. It has to be pinned: the wheel links it where it is.
///
/// Its output is an error of the kind [`TimerError::Stopped`] only if the thread of the timers is gone.
#[must_use = "it waits only while it is polled"]
pub struct GlobalTimerFuture {
    // In this order: the timer leaves the wheel before its handle of the timers goes.
    timer: Timer<TimerHandle>,
    /// The handle that keeps the thread.
    #[allow(dead_code, reason = "held for what its drop does")]
    timers: GlobalTimer,
}

impl GlobalTimerFuture {
    fn timer(self: Pin<&mut Self>) -> Pin<&mut Timer<TimerHandle>> {
        // SAFETY: nothing moves the timer out: there is no `Drop` of this type, and it is `Unpin` only if the timer is.
        unsafe { self.map_unchecked_mut(|this| &mut this.timer) }
    }
}

impl Future for GlobalTimerFuture {
    type Output = Result<(), TimerError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.timer().poll(cx)
    }
}

impl TimerFuture for GlobalTimerFuture {
    fn reset(self: Pin<&mut Self>, end: Deadline) {
        self.timer().reset(end);
    }

    fn disarm(self: Pin<&mut Self>) {
        self.timer().disarm();
    }

    fn deadline(&self) -> Deadline {
        self.timer.deadline()
    }

    fn is_armed(&self) -> bool {
        self.timer.is_armed()
    }

    fn is_elapsed(&self) -> bool {
        self.timer.is_elapsed()
    }
}

impl fmt::Debug for GlobalTimer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GlobalTimer").finish_non_exhaustive()
    }
}

impl fmt::Debug for GlobalTimerFuture {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GlobalTimerFuture").field("timer", &self.timer).finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_wait_ends_early_by_more_than_the_kernel_is_late() {
        for millis in [51, 1000, 3_600_000] {
            let left = Duration::from_millis(millis);
            let step = first_step(left);
            assert!(step + step / 1000 < left && step > left / 2, "{step:?} of {left:?}");
        }
        for whole in [Duration::ZERO, Duration::from_millis(50), Duration::MAX] {
            assert_eq!(first_step(whole), whole);
        }
    }
}
