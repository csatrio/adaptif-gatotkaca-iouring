//! The timers of the ring, as who waits for them sees them. Whoever drives the ring keeps them, in a wheel.

use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use adaptif_gatotkaca_timers::{
    Timer, TimerLocalHandle,
    contracts::{Deadline, TimerError, TimerFuture, Timers},
};

use super::Handle;

/// One timer of a ring, from [`Timers::timer`] of its [`Handle`]. No lock and mostly no system call, and nothing is allocated: the wheel
/// links it where it is, so it has to be pinned.
///
/// Its output is an error of the kind [`TimerError::Unsupported`] if whoever drives the ring keeps no timers, and of
/// [`TimerError::Stopped`] once the ring is closed, unless its time is over.
#[must_use = "it waits only while it is polled"]
pub struct RingTimer(Kept);

enum Kept {
    /// In the wheel of whoever drives the ring.
    Wheel(Timer<TimerLocalHandle>),
    /// Nobody keeps it. What it was set to.
    Nobody { end: Deadline, armed: bool },
}

impl RingTimer {
    /// The timer in the wheel, pinned as this is.
    fn kept(self: Pin<&mut Self>) -> Pin<&mut Kept> {
        // SAFETY: `Kept` is all there is, and nothing moves it out: there is no `Drop` of this type, and it is `Unpin` only if that is.
        unsafe { self.map_unchecked_mut(|this| &mut this.0) }
    }
}

impl Kept {
    fn split(self: Pin<&mut Self>) -> Split<'_> {
        // SAFETY: the timer is not moved: it is pinned again at once. The variant never changes, so it is dropped where it is.
        match unsafe { self.get_unchecked_mut() } {
            // SAFETY: as above.
            Kept::Wheel(timer) => Split::Wheel(unsafe { Pin::new_unchecked(timer) }),
            Kept::Nobody { end, armed } => Split::Nobody { end, armed },
        }
    }
}

/// [`Kept`], borrowed while pinned.
enum Split<'a> {
    Wheel(Pin<&'a mut Timer<TimerLocalHandle>>),
    Nobody { end: &'a mut Deadline, armed: &'a mut bool },
}

impl Future for RingTimer {
    type Output = Result<(), TimerError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match self.kept().split() {
            Split::Wheel(mut timer) => match timer.as_mut().poll(cx) {
                // The ring is closed, and nobody fires it any more. The clock still says whether it is over.
                Poll::Ready(Err(TimerError::Stopped)) if timer.deadline().is_over() => Poll::Ready(Ok(())),
                found => found,
            },
            Split::Nobody { armed, .. } if *armed => Poll::Ready(Err(TimerError::Unsupported)),
            Split::Nobody { .. } => Poll::Pending,
        }
    }
}

impl TimerFuture for RingTimer {
    fn reset(self: Pin<&mut Self>, to: Deadline) {
        match self.kept().split() {
            Split::Wheel(timer) => timer.reset(to),
            Split::Nobody { end, armed } => (*end, *armed) = (to, true),
        }
    }

    fn disarm(self: Pin<&mut Self>) {
        match self.kept().split() {
            Split::Wheel(timer) => timer.disarm(),
            Split::Nobody { armed, .. } => *armed = false,
        }
    }

    fn deadline(&self) -> Deadline {
        match &self.0 {
            Kept::Wheel(timer) => timer.deadline(),
            Kept::Nobody { end, .. } => *end,
        }
    }

    fn is_armed(&self) -> bool {
        match &self.0 {
            Kept::Wheel(timer) => timer.is_armed(),
            Kept::Nobody { armed, .. } => *armed,
        }
    }

    fn is_elapsed(&self) -> bool {
        match &self.0 {
            Kept::Wheel(timer) => timer.is_elapsed(),
            Kept::Nobody { .. } => false,
        }
    }
}

/// The timers of the ring, which whoever drives it keeps
/// ([`WorkQueue::timers`](gatotkaca_iouring_contracts::work::WorkQueue::timers)). The `timers` module of `gatotkaca-iouring-scheduler` has the futures.
impl Timers for Handle {
    type Timer = RingTimer;

    fn timer(&self, end: Deadline) -> RingTimer {
        match self.shared.queue.timers().downcast_ref::<TimerLocalHandle>() {
            Some(wheel) => RingTimer(Kept::Wheel(wheel.timer(end))),
            None => RingTimer(Kept::Nobody { end, armed: true }),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        pin::pin,
        task::Waker,
        time::{Duration, Instant},
    };

    use adaptif_gatotkaca_timers::{TimerLocalWheel, contracts::TimerDrive};

    use super::*;

    fn poll(timer: Pin<&mut RingTimer>) -> Poll<Result<(), TimerError>> {
        timer.poll(&mut Context::from_waker(Waker::noop()))
    }

    #[test]
    fn a_timer_in_a_wheel_is_reset_where_it_is() {
        let start = Instant::now();
        let at = |millis| Deadline::At(start + Duration::from_millis(millis));
        let wheel = TimerLocalWheel::new(start);
        let mut timer = pin!(RingTimer(Kept::Wheel(wheel.handle().timer(at(10)))));
        assert!(poll(timer.as_mut()).is_pending());
        timer.as_mut().reset(at(20));
        assert!(wheel.fire_due(start + Duration::from_millis(10)).is_ok_and(|woke| !woke));
        assert!(poll(timer.as_mut()).is_pending() && timer.is_armed() && timer.deadline() == at(20));
        assert!(wheel.fire_due(start + Duration::from_millis(20)).is_ok_and(|woke| woke));
        assert!(timer.is_elapsed() && poll(timer.as_mut()) == Poll::Ready(Ok(())));
        timer.as_mut().disarm();
        assert!(!timer.is_armed() && poll(timer.as_mut()).is_pending());
    }

    #[test]
    fn a_stopped_wheel_leaves_what_is_over_as_over() {
        let start = Instant::now();
        // Ticks so long that any time behind the start is beyond the present of the wheel.
        let wheel = TimerLocalWheel::with_tick(start, Duration::from_secs(60));
        let handle = wheel.handle();
        assert!(wheel.stop().is_ok());
        let later = start + Duration::from_secs(3600);
        for (end, expected) in [(Deadline::At(later), Err(TimerError::Stopped)), (Deadline::Never, Err(TimerError::Stopped))] {
            let timer = pin!(RingTimer(Kept::Wheel(handle.timer(end))));
            assert_eq!(poll(timer), Poll::Ready(expected));
        }
        let timer = pin!(RingTimer(Kept::Wheel(handle.timer(Deadline::At(Instant::now())))));
        assert_eq!(poll(timer), Poll::Ready(Ok(())));
    }

    #[test]
    fn who_keeps_no_timers_says_so() {
        let mut timer = pin!(RingTimer(Kept::Nobody { end: Deadline::Never, armed: true }));
        assert_eq!(poll(timer.as_mut()), Poll::Ready(Err(TimerError::Unsupported)));
        timer.as_mut().disarm();
        assert!(poll(timer.as_mut()).is_pending() && !timer.is_elapsed());
        timer.as_mut().reset(Deadline::Never);
        assert!(timer.is_armed());
    }
}
