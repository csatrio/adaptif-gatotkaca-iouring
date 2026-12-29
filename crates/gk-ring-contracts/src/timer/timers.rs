//! Who keeps the timers, and how far one is.

use std::task::{Poll, Waker};

use super::Deadline;
use crate::errors::RingError;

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
    fn who_keeps_no_timers_says_so() {
        let mut timer = Timer::default();
        assert_eq!(NoTimers.poll_timer(&mut timer, Deadline::Never, Waker::noop()), Poll::Ready(Err(RingError::NoTimers)));
        NoTimers.move_timer(&mut timer, Deadline::Never);
        assert_eq!(timer, Timer::New);
        NoTimers.drop_timer(timer);
    }
}
