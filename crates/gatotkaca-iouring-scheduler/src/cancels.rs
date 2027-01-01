//! What the kernel is to be asked again to cancel.

use std::{
    cell::{Cell, RefCell},
    mem,
    time::{Duration, Instant},
};

use gatotkaca_iouring_contracts::work::Missed;

#[derive(Default)]
pub(crate) struct Cancels {
    state: RefCell<State>,
    /// While false, there are none: looked at in every round.
    any: Cell<bool>,
    /// The setting `cancel_retry` is `Duration::MAX`: what was not found again and again is not asked for another time.
    once: bool,
}

/// Their ids, each once.
#[derive(Default)]
struct State {
    /// To be asked for at once.
    now: Vec<u64>,
    /// Those that were not found again and again, which can last.
    later: Vec<u64>,
    /// Since when `later` has some.
    since: Since,
}

#[derive(Clone, Copy, Default)]
enum Since {
    #[default]
    Never,
    At(Instant),
}

impl Cancels {
    pub(crate) fn new(retry: Duration) -> Self {
        Self { once: retry == Duration::MAX, ..Self::default() }
    }

    #[inline]
    pub(crate) fn any(&self) -> bool {
        self.any.get()
    }

    pub(crate) fn add(&self, id: u64, missed: Missed) {
        // Nothing tells when it ends: kept without ever being asked for, it would stay for good, and each one more.
        if self.once && missed == Missed::Again {
            return;
        }
        self.any.set(true);
        let mut state = self.state.borrow_mut();
        if state.now.contains(&id) {
            return;
        }
        match missed {
            Missed::First => {
                state.later.retain(|other| *other != id);
                state.now.push(id);
            }
            Missed::Again if state.later.contains(&id) => {}
            Missed::Again => {
                if state.later.is_empty() {
                    state.since = Since::At(Instant::now());
                }
                state.later.push(id);
            }
        }
    }

    /// How long until it is time to ask again. For one that was not found again and again that is done `every` so often.
    pub(crate) fn due_in(&self, every: Duration) -> Duration {
        let state = self.state.borrow();
        match state.since {
            _ if !state.now.is_empty() => Duration::ZERO,
            Since::At(since) if !state.later.is_empty() => every.saturating_sub(since.elapsed()),
            _ => Duration::MAX,
        }
    }

    /// Those that are to be asked for now.
    pub(crate) fn take(&self, every: Duration) -> Due<'_> {
        let mut state = self.state.borrow_mut();
        let mut ids = mem::take(&mut state.now);
        if matches!(state.since, Since::At(since) if since.elapsed() >= every) {
            ids.append(&mut state.later);
            state.since = Since::Never;
        }
        self.any.set(!state.later.is_empty());
        Due { cancels: self, ids }
    }
}

/// What is to be asked for now. Those that were not [`done`](Self::done) when this is dropped stay for the next time, also after a panic.
pub(crate) struct Due<'a> {
    cancels: &'a Cancels,
    ids: Vec<u64>,
}

impl Due<'_> {
    // OPTION: `None` if all are done.
    pub(crate) fn next(&self) -> Option<u64> {
        self.ids.last().copied()
    }

    /// The kernel will be asked for the one that [`next`](Self::next) returned.
    pub(crate) fn done(&mut self) {
        self.ids.pop();
    }
}

impl Drop for Due<'_> {
    fn drop(&mut self) {
        for id in &self.ids {
            self.cancels.add(*id, Missed::First);
        }
    }
}

#[cfg(test)]
mod tests {
    use Missed::{Again, First};

    use super::*;

    const HOUR: Duration = Duration::from_secs(3600);

    /// Asks for all that is due.
    fn ask(cancels: &Cancels, every: Duration) -> Vec<u64> {
        let (mut due, mut asked) = (cancels.take(every), Vec::new());
        while let Some(id) = due.next() {
            asked.push(id);
            due.done();
        }
        asked.sort_unstable();
        asked
    }

    #[test]
    fn each_is_asked_for_at_once_the_first_time_and_later_the_next() {
        let cancels = Cancels::default();
        assert_eq!((cancels.any(), cancels.due_in(HOUR)), (false, Duration::MAX));
        for id in [3, 4, 3] {
            cancels.add(id, First);
        }
        assert_eq!((cancels.any(), cancels.due_in(HOUR)), (true, Duration::ZERO));
        assert_eq!((ask(&cancels, HOUR), cancels.any(), ask(&cancels, HOUR)), (vec![3, 4], false, vec![]));
        cancels.add(3, Again);
        cancels.add(3, Again);
        assert!(cancels.due_in(HOUR) > HOUR / 2 && cancels.due_in(Duration::MAX) > HOUR && cancels.any());
        assert_eq!(cancels.due_in(Duration::ZERO), Duration::ZERO);
        // Another one does not wait for that.
        cancels.add(5, First);
        assert_eq!((cancels.due_in(HOUR), ask(&cancels, HOUR), cancels.any()), (Duration::ZERO, vec![5], true));
        assert_eq!((ask(&cancels, Duration::ZERO), cancels.any(), cancels.due_in(HOUR)), (vec![3], false, Duration::MAX));
        // One is never there twice.
        cancels.add(6, Again);
        cancels.add(6, First);
        cancels.add(6, Again);
        assert_eq!((ask(&cancels, Duration::ZERO), cancels.any()), (vec![6], false));
    }

    #[test]
    fn nothing_is_kept_for_what_is_never_asked_for_again() {
        let cancels = Cancels::new(Duration::MAX);
        cancels.add(3, Again);
        assert_eq!((cancels.any(), cancels.due_in(Duration::MAX)), (false, Duration::MAX));
        // The first time counts as before, and one that waits for it is not taken out.
        cancels.add(3, First);
        cancels.add(3, Again);
        assert_eq!((cancels.any(), ask(&cancels, Duration::MAX), cancels.any()), (true, vec![3], false));
        // With any other time it is kept.
        let cancels = Cancels::new(HOUR);
        cancels.add(3, Again);
        assert!(cancels.any());
    }

    #[test]
    fn what_could_not_be_asked_for_stays_the_first() {
        let cancels = Cancels::default();
        for id in [1, 2, 3] {
            cancels.add(id, First);
        }
        let mut due = cancels.take(HOUR);
        assert_eq!((due.next(), cancels.any()), (Some(3), false));
        due.done();
        assert_eq!(due.next(), Some(2));
        drop(due);
        assert_eq!((cancels.any(), cancels.due_in(HOUR), ask(&cancels, HOUR)), (true, Duration::ZERO, vec![1, 2]));
    }
}
