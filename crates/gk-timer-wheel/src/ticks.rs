//! What time it is, as a wheel counts it.

use std::time::{Duration, Instant};

use crate::NEVER;

/// Counts the time in ticks of one length, from when it was made. A tick is the finest that a wheel tells apart.
#[derive(Clone, Copy, Debug)]
pub struct Ticks {
    start: Instant,
    /// How long one is, in nanoseconds. Not zero.
    nanos: u64,
}

impl Ticks {
    /// Ticks of this length, and of at least a nanosecond.
    pub fn new(length: Duration) -> Self {
        Self { start: Instant::now(), nanos: nanos(length).max(1) }
    }

    /// How long one is.
    pub fn length(&self) -> Duration {
        Duration::from_nanos(self.nanos)
    }

    /// The tick that has begun.
    pub fn now(&self) -> u64 {
        nanos(self.start.elapsed()) / self.nanos
    }

    /// The first tick that begins at `time` or later: a timer for it is never early. One before the start is the start.
    pub fn at_or_after(&self, time: Instant) -> u64 {
        nanos(time.saturating_duration_since(self.start)).div_ceil(self.nanos)
    }

    /// How long until `tick` begins: `Duration::MAX` for [`NEVER`], and nothing for one that has begun.
    pub fn until(&self, tick: u64) -> Duration {
        if tick == NEVER {
            return Duration::MAX;
        }
        Duration::from_nanos(tick.saturating_mul(self.nanos)).saturating_sub(self.start.elapsed())
    }
}

/// As many as fit: more than 584 years become that.
fn nanos(time: Duration) -> u64 {
    // UNWRAP: does not panic. What is longer becomes the longest there is.
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_time_becomes_the_tick_that_is_not_before_it() {
        let ticks = Ticks::new(Duration::from_millis(1));
        let at = |nanos| ticks.at_or_after(ticks.start + Duration::from_nanos(nanos));
        assert_eq!([0, 1, 999_999, 1_000_000, 1_000_001].map(at), [0, 1, 1, 1, 2]);
        assert_eq!(ticks.at_or_after(ticks.start - Duration::from_nanos(1)), 0);
        assert_eq!((ticks.until(NEVER), ticks.until(0)), (Duration::MAX, Duration::ZERO));
        let left = ticks.until(3_600_000);
        assert!(left <= Duration::from_secs(3600) && left > Duration::from_secs(3000), "{left:?}");
        assert!(ticks.until(NEVER - 1) > left);
    }

    #[test]
    fn a_tick_has_any_length_but_none() {
        for (length, is) in [(Duration::ZERO, Duration::from_nanos(1)), (Duration::MAX, Duration::from_nanos(u64::MAX))] {
            let ticks = Ticks::new(length);
            assert_eq!(ticks.length(), is);
            assert!(ticks.at_or_after(ticks.start + Duration::from_secs(1)) > 0);
        }
    }
}
