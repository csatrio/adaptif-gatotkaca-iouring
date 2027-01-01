//! The entries that nobody needs at the moment, and that can be stopped so that an operation gets their slot.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    rc::Weak,
};

use gatotkaca_iouring_contracts::work::{Idle, Place};

pub(crate) struct Offers {
    /// The setting `stop_idle_multishot`.
    wanted: bool,
    state: RefCell<State>,
    /// `State::stopping` has some: looked at before every sleep.
    any_stopping: Cell<bool>,
}

#[derive(Default)]
struct State {
    /// By their numbers, the one that was offered first in front. One that is needed again stays here until it is asked: so an entry that is idle now
    /// and then costs nothing each time.
    open: BTreeMap<u64, Weak<dyn Idle>>,
    /// Those that were asked and have not ended yet. Their slots will be free, so nobody else is asked for them.
    stopping: BTreeSet<u64>,
    /// The number of the next one.
    next: u64,
}

impl Offers {
    pub(crate) fn new(wanted: bool) -> Self {
        Self { wanted, state: RefCell::default(), any_stopping: Cell::new(false) }
    }

    pub(crate) fn add(&self, owner: Weak<dyn Idle>) -> Place {
        if !self.wanted {
            return Place::New;
        }
        let mut state = self.state.borrow_mut();
        let number = state.next;
        state.next += 1;
        state.open.insert(number, owner);
        Place::Number(number)
    }

    pub(crate) fn withdraw(&self, place: Place) {
        let Place::Number(number) = place else { return };
        let mut state = self.state.borrow_mut();
        // Only its memory goes with it, no code of others.
        if state.open.remove(&number).is_none() {
            state.stopping.remove(&number);
        }
        self.any_stopping.set(!state.stopping.is_empty());
    }

    #[inline]
    pub(crate) fn any_stopping(&self) -> bool {
        self.any_stopping.get()
    }

    /// See to it that `count` are stopping, if there are so many that nobody needs. Whether one was asked that was not before.
    pub(crate) fn stop(&self, count: usize) -> bool {
        // Those that come while this asks are for the next time.
        let mut left = self.state.borrow().open.len();
        let mut any = false;
        while left > 0
            && let Some((number, owner)) = self.next_for(count)
        {
            left -= 1;
            // The state is not borrowed: the owner uses the ring.
            if owner.upgrade().is_some_and(|owner| owner.stop_if_idle()) {
                any = true;
            } else {
                self.withdraw(Place::Number(number));
            }
        }
        any
    }

    // OPTION: `None` if `count` are stopping, or none is left to ask. The one returned counts as stopping from now on, as it can end while it is asked.
    fn next_for(&self, count: usize) -> Option<(u64, Weak<dyn Idle>)> {
        let mut state = self.state.borrow_mut();
        if state.stopping.len() >= count {
            return None;
        }
        let (number, owner) = state.open.pop_first()?;
        state.stopping.insert(number);
        self.any_stopping.set(true);
        Some((number, owner))
    }
}

#[cfg(test)]
mod tests {
    use std::rc::Rc;

    use super::*;

    /// Says how often it was asked.
    struct Entry {
        idle: Cell<bool>,
        asked: Cell<usize>,
    }

    impl Idle for Entry {
        fn stop_if_idle(&self) -> bool {
            self.asked.set(self.asked.get() + 1);
            self.idle.get()
        }
    }

    fn entry(idle: bool) -> Rc<Entry> {
        Rc::new(Entry { idle: Cell::new(idle), asked: Cell::new(0) })
    }

    fn offer(offers: &Offers, entry: &Rc<Entry>) -> Place {
        let owner: Rc<dyn Idle> = entry.clone();
        offers.add(Rc::downgrade(&owner))
    }

    #[test]
    fn as_many_are_stopped_as_are_missing_and_the_first_first() {
        let offers = Offers::new(true);
        let entries = [entry(true), entry(false), entry(true), entry(true)];
        let places = entries.each_ref().map(|entry| offer(&offers, entry));
        let asked = || entries.each_ref().map(|entry| entry.asked.get());
        assert!(!offers.stop(0) && !offers.any_stopping());
        // The second is needed, so the third is asked for it.
        assert!(offers.stop(2) && offers.any_stopping());
        assert_eq!(asked(), [1, 1, 1, 0]);
        // Both are on their way.
        assert!(!offers.stop(2));
        assert_eq!(asked(), [1, 1, 1, 0]);
        offers.withdraw(places[0]);
        assert!(offers.any_stopping() && !offers.stop(1));
        assert!(offers.stop(2));
        assert_eq!(asked(), [1, 1, 1, 1]);
        for place in [places[2], places[3], places[3], places[1], Place::New] {
            offers.withdraw(place);
        }
        assert!(!offers.any_stopping() && !offers.stop(5));
        // Who said no offers again.
        entries[1].idle.set(true);
        assert_ne!(offer(&offers, &entries[1]), places[1]);
        assert!(offers.stop(1));
    }

    #[test]
    fn nothing_is_kept_for_what_is_gone_or_not_wanted() {
        let offers = Offers::new(true);
        let (gone, taken_back) = (entry(true), entry(true));
        offer(&offers, &gone);
        offers.withdraw(offer(&offers, &taken_back));
        drop(gone);
        assert!(!offers.stop(1) && !offers.any_stopping());
        assert_eq!((taken_back.asked.get(), Rc::weak_count(&taken_back)), (0, 0));
        let off = Offers::new(false);
        assert_eq!((offer(&off, &taken_back), Rc::weak_count(&taken_back)), (Place::New, 0));
        assert!(!off.stop(1));
    }

    /// An entry that says no, and offers itself at once.
    struct Eager(Rc<Offers>, RefCell<Weak<dyn Idle>>);

    impl Idle for Eager {
        fn stop_if_idle(&self) -> bool {
            self.0.add(self.1.borrow().clone());
            false
        }
    }

    #[test]
    fn asking_ends_and_an_owner_may_use_the_offers() {
        let offers = Rc::new(Offers::new(true));
        let nobody: Weak<Entry> = Weak::new();
        let eager: Rc<Eager> = Rc::new(Eager(offers.clone(), RefCell::new(nobody)));
        let owner: Rc<dyn Idle> = eager.clone();
        *eager.1.borrow_mut() = Rc::downgrade(&owner);
        offers.add(Rc::downgrade(&owner));
        assert!(!offers.stop(1));
    }
}
