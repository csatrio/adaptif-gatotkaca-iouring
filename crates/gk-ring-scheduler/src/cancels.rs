//! What the kernel is to be asked again to cancel.

use std::{
    cell::{Cell, RefCell},
    time::{Duration, Instant},
};

#[derive(Default)]
pub(crate) struct Cancels {
    /// Their ids, each once.
    ids: RefCell<Vec<u64>>,
    /// While false, `ids` is empty: looked at in every round.
    any: Cell<bool>,
    last: Cell<Last>,
}

/// When the kernel was asked again last.
#[derive(Clone, Copy, Default)]
enum Last {
    #[default]
    Never,
    At(Instant),
}

impl Cancels {
    #[inline]
    pub(crate) fn any(&self) -> bool {
        self.any.get()
    }

    pub(crate) fn add(&self, id: u64) {
        let mut ids = self.ids.borrow_mut();
        if !ids.contains(&id) {
            ids.push(id);
        }
        self.any.set(true);
    }

    /// How long until it is time to ask again, which is done `every` so often.
    pub(crate) fn due_in(&self, every: Duration) -> Duration {
        match self.last.get() {
            Last::Never => Duration::ZERO,
            Last::At(last) => every.saturating_sub(last.elapsed()),
        }
    }

    /// All of them, to be asked for now.
    pub(crate) fn take(&self) -> Vec<u64> {
        self.last.set(Last::At(Instant::now()));
        self.any.set(false);
        self.ids.take()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_time_is_at_once_and_the_next_later() {
        let (cancels, hour) = (Cancels::default(), Duration::from_secs(3600));
        assert!(!cancels.any());
        for id in [3, 4, 3] {
            cancels.add(id);
        }
        assert_eq!((cancels.any(), cancels.due_in(hour)), (true, Duration::ZERO));
        assert_eq!((cancels.take(), cancels.any(), cancels.take()), (vec![3, 4], false, vec![]));
        cancels.add(3);
        assert!(cancels.due_in(hour) > hour / 2);
        assert_eq!(cancels.due_in(Duration::ZERO), Duration::ZERO);
        assert!(cancels.due_in(Duration::MAX) > hour, "never again");
    }
}
