//! Waiting for a time: until when, and who keeps the timers.

use std::{
    task::{Poll, Waker},
    time::{Duration, Instant},
};

use crate::errors::RingError;

/// A point in time to wait for, or none. The earlier one is the smaller.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Deadline {
    /// This one.
    At(Instant),
    /// It never comes.
    Never,
}

impl Deadline {
    /// `limit` from now. `Duration::MAX`, and what is further away than an `Instant` can say, is never.
    pub fn after(limit: Duration) -> Self {
        if limit == Duration::MAX {
            return Self::Never;
        }
        Instant::now().checked_add(limit).map_or(Self::Never, Self::At)
    }

    /// Whether it has come.
    pub fn is_over(self) -> bool {
        match self {
            Self::At(time) => time <= Instant::now(),
            Self::Never => false,
        }
    }
}

impl From<Instant> for Deadline {
    fn from(time: Instant) -> Self {
        Self::At(time)
    }
}

/// How far a timer is. Who waits keeps it, and only the [`Timers`] it is registered with change it.
#[derive(Debug, Default, PartialEq, Eq)]
pub enum Timer {
    /// It is not registered.
    #[default]
    New,
    /// It is, under this number.
    Number(u64),
    /// Its time has come, and it is not registered any more.
    Over,
}

/// What keeps timers and wakes the tasks that wait for them. Which one is the choice of who waits:
///
/// - The handle of a ring keeps those of its own thread. Nothing is locked and no other thread is involved: the cheap ones, for the limits
///   of what the ring does.
/// - `GlobalTimer` of `gk-ring-timers` has a thread for them. They can be waited for on any thread, for a time that holds for several.
///
/// The futures of `gk-ring-timers` take either.
pub trait Timers {
    /// Whether the time `end` has come. Otherwise the task of `waker` is woken when it has. The first call registers `timer`; `end` counts
    /// only then, and [`move_timer`](Self::move_timer) changes it later. Never too early, and later by as much as a tick of these timers.
    ///
    /// An error is for timers that nobody drives, or not any more.
    fn poll_timer(&self, timer: &mut Timer, end: Deadline, waker: &Waker) -> Poll<Result<(), RingError>>;

    /// Wait for `end` instead. A timer that is registered wakes its task then, without being polled again. Another one has to be polled.
    fn move_timer(&self, timer: &mut Timer, end: Deadline);

    /// Nobody waits for `timer` any more.
    fn drop_timer(&self, timer: Timer);
}

/// Keeps no timer, and refuses each with [`RingError::NoTimers`].
pub struct NoTimers;

impl Timers for NoTimers {
    fn poll_timer(&self, _timer: &mut Timer, _end: Deadline, _waker: &Waker) -> Poll<Result<(), RingError>> {
        Poll::Ready(Err(RingError::NoTimers))
    }

    fn move_timer(&self, _timer: &mut Timer, _end: Deadline) {}

    fn drop_timer(&self, _timer: Timer) {}
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_deadline_is_a_time_or_never() {
        let [now, later] = [Duration::ZERO, Duration::from_secs(60)].map(Deadline::after);
        assert!(now < later && later < Deadline::Never && later == later.min(Deadline::Never));
        assert_eq!([now, later, Deadline::Never].map(Deadline::is_over), [true, false, false]);
        for endless in [Duration::MAX, Duration::MAX - Duration::from_nanos(1)] {
            assert_eq!(Deadline::after(endless), Deadline::Never);
        }
        assert!(Deadline::from(Instant::now()).is_over());
    }

    #[test]
    fn who_keeps_no_timers_says_so() {
        let mut timer = Timer::default();
        assert_eq!(NoTimers.poll_timer(&mut timer, Deadline::Never, Waker::noop()), Poll::Ready(Err(RingError::NoTimers)));
        NoTimers.move_timer(&mut timer, Deadline::Never);
        assert_eq!(timer, Timer::New);
        NoTimers.drop_timer(timer);
    }
}
