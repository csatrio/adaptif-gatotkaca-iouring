//! Until when.

use std::time::{Duration, Instant};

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
}
