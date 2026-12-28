//! The table of what is in flight, and what each completion means for it. No I/O and no foreign code: whatever may run code
//! of a caller (a waker, an owner, dropped data) is handed out as [`Work`], to be run once the table is not borrowed.

use std::{rc::Rc, task::Waker};

use gk_ring_contracts::{
    completion::{Completion, Completions, Ends, F_MORE, more},
    errors::RingError,
    work::{Abandoned, Work},
};

// An id is the slot in bits 0..24 and its generation in 24..56. `user_data` is the id with the number of the entry in 56..63.
// Bit 63 marks what belongs to no slot. A slot and generation are used together only once: a late completion or an old token
// never names something newer.
const GENERATION: u64 = 1 << 24;
const ENTRY_SHIFT: u32 = 56;
/// What is left of a `user_data` without the number of its entry: an id, or something with bit 63 that is none.
const ID: u64 = !(0x7f << ENTRY_SHIFT);
/// The bit in the id of a slot that is not in use. It lies outside [`ID`], so no `user_data` names such a slot. It is also where
/// the last generation of a slot overflows to.
const UNUSED: u64 = 1 << ENTRY_SHIFT;
/// As many as there are numbers for.
const MAX_SLOTS: u32 = GENERATION as u32;
/// The end of the list of free slots: the index of none.
const END: u32 = u32::MAX;
/// The most entries that can be started together: the last number is that of `IGNORED`.
pub(super) const MAX_ENTRIES: usize = 127;
/// The `user_data` of an entry whose completion nobody looks at.
pub(super) const IGNORED: u64 = u64::MAX;

/// Names what was started with [`Handle::start_entries`](super::Handle::start_entries) or [`Handle::open_inbox`](super::Handle::open_inbox). A token whose work has ended names
/// nothing: using it does nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Token(pub(super) u64);

impl Token {
    /// The `user_data` of a completion for this token's owner, e.g. for a message another ring sends to an inbox.
    pub fn user_data(self) -> u64 {
        self.0
    }
}

/// The index of the slot `id` names.
fn index(id: u64) -> u32 {
    id as u32 % MAX_SLOTS
}

/// The `user_data` of entry number `entry` of `token`.
pub(super) fn entry_user_data(token: Token, entry: usize) -> u64 {
    debug_assert!(entry < MAX_ENTRIES);
    token.0 | (entry as u64) << ENTRY_SHIFT
}

/// What a slot is used for. The parts of it that last (the result, whether a cancel makes sense) are beside it in the [`Slot`],
/// so that a step only writes what it changes.
pub(super) enum State {
    /// Not in use. `next`: the one after it in the list of free slots.
    Free {
        next: u32,
    },
    /// An operation whose future lives and was not polled yet.
    Started,
    /// An operation a task waits for.
    Waiting(Waker),
    /// The kernel is done; the future has not looked yet.
    Done,
    /// The future was dropped before the kernel was done: this is its data.
    Dropped(Box<dyn Abandoned>),
    /// Entries with an owner. `left`: last completions still to come.
    Owned {
        owner: Rc<dyn Completions>,
        entries: u8,
        left: u8,
    },
    Inbox(Rc<dyn Completions>),
}

struct Slot {
    /// The id of what is in the slot. While it is not in use, the id it has next with the bit [`UNUSED`].
    id: u64,
    state: State,
    /// The result and flags of an operation: of its first completion.
    res: i32,
    flags: u32,
    /// The first completion of an operation came. More follow, unless it is done.
    has_result: bool,
    /// Whether dropping the future or the ring asks the kernel to stop it.
    cancellable: bool,
    /// The shutdown asked the kernel to cancel it.
    cancelled: bool,
}

/// What [`Slots::poll`] found.
pub(super) enum Polled {
    Ready(i32, u32),
    /// The task that asks is the one that will be woken.
    Waiting,
    /// Call [`Slots::set_waker`] with a clone of the waker, made while the table is not borrowed.
    NeedsWaker,
}

/// What [`Slots::set_waker`] did.
pub(super) enum Stored {
    First,
    /// The waker that was there before.
    Replaced(Waker),
    /// The operation completed meanwhile, and its result is there to poll.
    Refused(Waker),
}

/// What a dropped future finds.
pub(super) enum Found {
    /// The operation is done, and its slot is free again.
    Done(i32, u32),
    /// The kernel is not done with it: its data goes to [`Slots::keep`].
    InFlight,
    /// The ring closed while the kernel may still have used it: its data must never be freed.
    Lost,
}

/// Room for one more in the table: the only way to put something in. Asked for before the entries are queued, and filled after,
/// so that nothing has to be taken back.
#[must_use = "without a slot nobody hears of the completions"]
pub(super) struct Vacant<'a> {
    /// The first of the list of free slots.
    slot: &'a mut Slot,
    free: &'a mut u32,
}

pub(super) struct Slots {
    slots: Vec<Slot>,
    /// The first of the free slots. The one used last comes first.
    free: u32,
    /// How many slots are neither in use nor free, because their generations are used up.
    retired: usize,
    /// How many may be in use at once.
    limit: usize,
}

impl Slots {
    /// A table for at most `limit` at once.
    pub(super) fn new(limit: u32) -> Result<Self, RingError> {
        if !(1..=MAX_SLOTS).contains(&limit) {
            return Err(RingError::InvalidMaxInFlight);
        }
        Ok(Self { slots: Vec::new(), free: END, retired: 0, limit: limit as usize })
    }

    /// Room for one more, or an error if as much is in use as may be.
    pub(super) fn vacant(&mut self) -> Result<Vacant<'_>, RingError> {
        // A free slot is always within the limit: apart from the retired ones, there are never more slots than that.
        if self.free == END {
            self.grow()?;
        }
        Ok(Vacant { slot: &mut self.slots[self.free as usize], free: &mut self.free })
    }

    /// Add a slot, when none is free.
    #[cold]
    fn grow(&mut self) -> Result<(), RingError> {
        let index = self.slots.len() as u32;
        if self.slots.len() - self.retired >= self.limit || index >= MAX_SLOTS {
            return Err(RingError::TooManyInFlight);
        }
        let (id, state) = (u64::from(index) | UNUSED, State::Free { next: END });
        self.slots.push(Slot { id, state, res: 0, flags: 0, has_result: false, cancellable: false, cancelled: false });
        self.free = index;
        Ok(())
    }

    /// The slot that `user_data` names, if it still means the same thing.
    // OPTION: an old token or a late completion names no slot, and a stand-in for one could be written to by mistake.
    fn get(&mut self, user_data: u64) -> Option<&mut Slot> {
        let id = user_data & ID;
        match self.slots.get_mut(index(id) as usize) {
            Some(slot) if slot.id == id => Some(slot),
            _ => None,
        }
    }

    /// Free a slot in use and hand out what it held.
    fn release(&mut self, index: u32) -> State {
        let slot = &mut self.slots[index as usize];
        slot.id += GENERATION;
        // A slot whose generations are used up is never used again.
        let next = if slot.id & UNUSED == 0 {
            slot.id |= UNUSED;
            std::mem::replace(&mut self.free, index)
        } else {
            self.retired += 1;
            END
        };
        std::mem::replace(&mut slot.state, State::Free { next })
    }

    /// The result and flags of an operation that is [`State::Done`], which frees the slot.
    fn take_result(&mut self, index: u32) -> (i32, u32) {
        let Slot { res, flags, .. } = self.slots[index as usize];
        // `Done` holds nothing. To forget it spares every operation the code that drops a state.
        std::mem::forget(self.release(index));
        (res, flags)
    }

    /// Close an inbox. What it hands out, with the owner in it, is to be dropped once the table is not borrowed.
    pub(super) fn close_inbox(&mut self, token: Token) -> State {
        match self.get(token.0) {
            Some(Slot { state: State::Inbox(_), .. }) => self.release(index(token.0)),
            _ => State::Done,
        }
    }

    /// A completion arrived. What it leaves to do, if anything, goes to `queue`.
    pub(super) fn complete(&mut self, user_data: u64, res: i32, flags: u32, queue: impl FnOnce(Work)) {
        let Some(slot) = self.get(user_data) else { return };
        let more = more(flags);
        match &mut slot.state {
            State::Started | State::Waiting(_) | State::Dropped(_) => {
                if !slot.has_result {
                    (slot.res, slot.flags, slot.has_result) = (res, flags & !F_MORE, true);
                }
                if more {
                    return;
                }
                let (res, flags) = (slot.res, slot.flags);
                if let State::Dropped(_) = slot.state {
                    if let State::Dropped(data) = self.release(index(user_data)) {
                        queue(Work::Discard(data, res, flags));
                    }
                } else if let State::Waiting(waker) = std::mem::replace(&mut slot.state, State::Done) {
                    queue(Work::Wake(waker, res));
                }
            }
            State::Owned { owner, left, .. } => {
                *left -= u8::from(!more);
                let last = *left == 0;
                let completion = Completion { res, flags, entry: (user_data >> ENTRY_SHIFT) as u8, last };
                if !last {
                    queue(Work::Deliver(owner.clone(), completion));
                } else if let State::Owned { owner, .. } = self.release(index(user_data)) {
                    queue(Work::Deliver(owner, completion));
                }
            }
            State::Inbox(owner) => queue(Work::Deliver(owner.clone(), Completion { res, flags, entry: 0, last: false })),
            // The kernel posts nothing after the last completion.
            State::Done | State::Free { .. } => {}
        }
    }

    /// The future of an operation asks for its result, which frees the slot.
    pub(super) fn poll(&mut self, token: Token, waker: &Waker) -> Polled {
        // There is no result of what was in flight when the ring closed: the buffer can never be handed back.
        let Some(slot) = self.get(token.0) else { return Polled::Waiting };
        match &slot.state {
            State::Done => {
                let (res, flags) = self.take_result(index(token.0));
                Polled::Ready(res, flags)
            }
            State::Waiting(known) if known.will_wake(waker) => Polled::Waiting,
            _ => Polled::NeedsWaker,
        }
    }

    /// Store the waker of an operation. A waker that comes back is to be dropped while the table is not borrowed.
    pub(super) fn set_waker(&mut self, token: Token, new: Waker) -> Stored {
        match self.get(token.0) {
            Some(Slot { state: State::Waiting(known), .. }) => Stored::Replaced(std::mem::replace(known, new)),
            Some(Slot { state: state @ State::Started, .. }) => {
                // `Started` holds nothing to drop.
                std::mem::forget(std::mem::replace(state, State::Waiting(new)));
                Stored::First
            }
            _ => Stored::Refused(new),
        }
    }

    /// The future of an operation is dropped. If the operation is done, this frees the slot.
    pub(super) fn abandon(&mut self, token: Token) -> Found {
        match self.get(token.0) {
            Some(Slot { state: State::Done, .. }) => {
                let (res, flags) = self.take_result(index(token.0));
                Found::Done(res, flags)
            }
            Some(_) => Found::InFlight,
            _ => Found::Lost,
        }
    }

    /// Keep the data of an operation whose future is dropped, until the kernel is done. Hands out the state it had, to be dropped
    /// while the table is not borrowed, and whether a cancel makes sense. `Err` if it is not in flight.
    pub(super) fn keep(&mut self, token: Token, data: Box<dyn Abandoned>) -> Result<(State, bool), Box<dyn Abandoned>> {
        match self.get(token.0) {
            Some(slot) if slot.awaited() => {
                // With a result the work is done, and only the release of the memory is awaited.
                let cancel = slot.cancellable && !slot.has_result;
                Ok((std::mem::replace(&mut slot.state, State::Dropped(data)), cancel))
            }
            _ => Err(data),
        }
    }

    /// How many entries of `token` a cancel has to name; 0 if there is nothing to cancel.
    pub(super) fn cancel_count(&mut self, token: Token) -> u8 {
        match self.get(token.0) {
            Some(slot) => slot.entries(),
            _ => 0,
        }
    }

    /// For the shutdown: how many the kernel still uses, and those that were not cancelled yet.
    pub(super) fn in_flight(&self) -> (usize, Vec<Token>) {
        let (mut count, mut cancel) = (0, Vec::new());
        for slot in self.slots.iter().filter(|slot| slot.entries() > 0) {
            count += 1;
            if slot.cancellable && !slot.cancelled {
                cancel.push(Token(slot.id));
            }
        }
        (count, cancel)
    }

    pub(super) fn mark_cancelled(&mut self, token: Token) {
        if let Some(slot) = self.get(token.0) {
            slot.cancelled = true;
        }
    }

    /// The ring closes. Data the kernel may still use is leaked, and a future that waits for it finds nothing any more. Returns
    /// what is to be dropped once the table is not borrowed.
    pub(super) fn close(&mut self) -> Vec<State> {
        let mut let_go = Vec::new();
        for slot in &mut self.slots {
            if let State::Free { .. } | State::Done = slot.state {
                continue;
            }
            // Without an id nothing reaches the slot, and outside the list of free ones it is never used again.
            slot.id |= UNUSED;
            match std::mem::replace(&mut slot.state, State::Free { next: END }) {
                State::Dropped(data) => std::mem::forget(data),
                State::Owned { owner, .. } => std::mem::forget(owner),
                state => let_go.push(state),
            }
        }
        let_go
    }
}

impl State {
    /// Of entries that `owner` hears of.
    pub(super) fn owned(owner: Rc<dyn Completions>, entries: u8, ends: Ends) -> Self {
        let left = match ends {
            Ends::Each => entries,
            Ends::Once => 1,
        };
        Self::Owned { owner, entries, left }
    }
}

impl Slot {
    /// Whether an operation is in flight whose future lives.
    fn awaited(&self) -> bool {
        matches!(self.state, State::Started | State::Waiting(_))
    }

    /// How many entries the kernel may still be busy with.
    fn entries(&self) -> u8 {
        match self.state {
            State::Started | State::Waiting(_) | State::Dropped(_) => 1,
            State::Owned { entries, .. } => entries,
            State::Free { .. } | State::Done | State::Inbox(_) => 0,
        }
    }
}

impl Vacant<'_> {
    /// The token of what is put here.
    pub(super) fn token(&self) -> Token {
        Token(self.slot.id & !UNUSED)
    }

    /// Put `state` in: that of an operation, of entries with an owner, or of an inbox.
    pub(super) fn fill(self, state: State, cancellable: bool) -> Token {
        let token = self.token();
        let Self { slot, free } = self;
        // Always: the slot is from the list of free ones.
        if let State::Free { next } = slot.state {
            *free = next;
            // Nor does `Free` hold anything to drop.
            std::mem::forget(std::mem::replace(&mut slot.state, state));
        }
        (slot.id, slot.has_result, slot.cancellable, slot.cancelled) = (token.0, false, cancellable, false);
        token
    }
}

#[cfg(test)]
mod tests {
    use std::{
        cell::{Cell, RefCell},
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering::Relaxed},
        },
        task::Wake,
    };

    use super::*;

    /// What is put in, by the short names of the tests.
    impl Vacant<'_> {
        fn operation(self, cancellable: bool) -> Token {
            self.fill(State::Started, cancellable)
        }

        fn owned(self, owner: Rc<dyn Completions>, entries: u8, ends: Ends) -> Token {
            self.fill(State::owned(owner, entries, ends), true)
        }

        fn inbox(self, owner: Rc<dyn Completions>) -> Token {
            self.fill(State::Inbox(owner), false)
        }
    }

    const MORE: u32 = 1 << 1;

    /// Data that counts how often it was discarded or dropped.
    struct Data {
        discarded: Rc<Cell<Option<i32>>>,
        /// Counts the copies that were not freed.
        _alive: Rc<()>,
    }

    impl Abandoned for Data {
        fn discard(self: Box<Self>, res: i32, _flags: u32) {
            self.discarded.set(Some(res));
        }
    }

    fn data() -> (Box<Data>, Rc<Cell<Option<i32>>>, Rc<()>) {
        let (discarded, alive) = (Rc::new(Cell::new(None)), Rc::new(()));
        (Box::new(Data { discarded: discarded.clone(), _alive: alive.clone() }), discarded, alive)
    }

    #[derive(Default)]
    struct Log(RefCell<Vec<Completion>>);

    impl Completions for Log {
        fn completed(&self, completion: Completion) {
            self.0.borrow_mut().push(completion);
        }
    }

    #[derive(Default)]
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Relaxed);
        }
    }

    /// What a completion leaves to do: one piece of work or none.
    fn complete(slots: &mut Slots, user_data: u64, res: i32, flags: u32) -> Vec<Work> {
        let mut work = Vec::new();
        slots.complete(user_data, res, flags, |found| work.push(found));
        work
    }

    fn run(work: Vec<Work>) {
        work.into_iter().for_each(|work| work.run(|waker, _| waker.wake()));
    }

    /// The last generation a slot can have.
    const LAST: u64 = u32::MAX as u64;

    /// End an operation, so that its slot is free.
    fn free(slots: &mut Slots, token: Token) {
        assert!(complete(slots, token.0, 0, 0).is_empty());
        assert!(matches!(slots.abandon(token), Found::Done(0, 0)));
    }

    #[test]
    fn a_result_is_handed_out_once_and_wakes_the_last_task_that_asked() -> Result<(), RingError> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let token = slots.vacant()?.operation(true);
        let (first, second) = (Arc::new(Count::default()), Arc::new(Count::default()));
        let (a, b) = (Waker::from(first.clone()), Waker::from(second.clone()));
        assert!(matches!(slots.poll(token, &a), Polled::NeedsWaker));
        assert!(matches!(slots.set_waker(token, a.clone()), Stored::First));
        // `will_wake` is best effort: miri makes it say no even here.
        assert_eq!(matches!(slots.poll(token, &a), Polled::Waiting), a.clone().will_wake(&a));
        assert!(matches!(slots.poll(token, &b), Polled::NeedsWaker));
        assert_eq!(Arc::strong_count(&first), 3, "one here, one in `a`, one stored");
        assert!(matches!(slots.set_waker(token, b.clone()), Stored::Replaced(_)));
        assert_eq!(Arc::strong_count(&first), 2, "the replaced waker is handed out");
        let Some(Work::Wake(woken, 7)) = complete(&mut slots, token.0, 7, 0).pop() else { panic!("no wake") };
        woken.wake();
        assert_eq!((first.0.load(Relaxed), second.0.load(Relaxed)), (0, 1));
        assert!(matches!(slots.set_waker(token, a.clone()), Stored::Refused(_)));
        assert!(matches!(slots.poll(token, &b), Polled::Ready(7, 0)));
        assert_eq!(slots.cancel_count(token), 0);
        Ok(())
    }

    #[test]
    fn the_first_result_counts_and_the_last_completion_ends() -> Result<(), RingError> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let token = slots.vacant()?.operation(true);
        assert!(complete(&mut slots, token.0, 100, MORE).is_empty());
        assert!(matches!(slots.poll(token, Waker::noop()), Polled::NeedsWaker));
        assert!(complete(&mut slots, token.0, 0, 0).is_empty());
        assert!(matches!(slots.poll(token, Waker::noop()), Polled::Ready(100, 0)));
        Ok(())
    }

    #[test]
    fn dropped_data_lives_until_the_last_completion() -> Result<(), RingError> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let token = slots.vacant()?.operation(true);
        let (boxed, discarded, alive) = data();
        assert!(matches!(slots.abandon(token), Found::InFlight));
        assert!(matches!(slots.keep(token, boxed), Ok((State::Started, true))));
        run(complete(&mut slots, token.0, 5, MORE));
        assert_eq!((discarded.get(), Rc::strong_count(&alive)), (None, 2));
        run(complete(&mut slots, token.0, 0, 0));
        assert_eq!((discarded.get(), Rc::strong_count(&alive)), (Some(5), 1));
        Ok(())
    }

    #[test]
    fn dropping_says_when_a_cancel_makes_sense() -> Result<(), RingError> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let never = slots.vacant()?.operation(false);
        assert!(matches!(slots.keep(never, data().0), Ok((_, false))));
        let half = slots.vacant()?.operation(true);
        assert!(complete(&mut slots, half.0, 1, MORE).is_empty());
        assert!(matches!(slots.keep(half, data().0), Ok((_, false))));
        let done = slots.vacant()?.operation(true);
        assert!(complete(&mut slots, done.0, -9, 0).is_empty());
        assert!(slots.keep(done, data().0).is_err(), "nothing to wait for");
        assert!(matches!(slots.abandon(done), Found::Done(-9, 0)));
        assert!(matches!(slots.abandon(done), Found::Lost), "its slot is free");
        run(complete(&mut slots, never.0, 0, 0));
        run(complete(&mut slots, half.0, 0, 0));
        Ok(())
    }

    #[test]
    fn a_stale_token_reaches_nothing() -> Result<(), RingError> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let old = slots.vacant()?.operation(true);
        assert!(complete(&mut slots, old.0, 1, 0).is_empty());
        assert!(matches!(slots.poll(old, Waker::noop()), Polled::Ready(1, 0)));
        let new = slots.vacant()?.operation(true);
        assert_eq!(index(new.0), index(old.0), "the slot is used again");
        assert!(complete(&mut slots, old.0, 2, 0).is_empty());
        assert_eq!((slots.cancel_count(old), slots.cancel_count(new)), (0, 1));
        assert!(complete(&mut slots, IGNORED, 3, 0).is_empty());
        assert!(matches!(slots.poll(new, Waker::noop()), Polled::NeedsWaker));
        Ok(())
    }

    #[test]
    fn an_owner_hears_of_every_completion_and_of_the_last_one() -> Result<(), RingError> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let log = Rc::new(Log::default());
        let token = slots.vacant()?.owned(log.clone(), 2, Ends::Each);
        for (entry, res, flags) in [(0, 1, MORE), (1, 2, 0), (0, 3, MORE), (0, 4, 0)] {
            run(complete(&mut slots, entry_user_data(token, entry), res, flags));
        }
        let seen: Vec<_> = log.0.borrow().iter().map(|c| (c.entry, c.res, c.last)).collect();
        assert_eq!(seen, [(0, 1, false), (1, 2, false), (0, 3, false), (0, 4, true)]);
        assert_eq!(Rc::strong_count(&log), 1, "the owner is let go");
        Ok(())
    }

    #[test]
    fn a_quiet_chain_ends_with_its_one_completion() -> Result<(), RingError> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let log = Rc::new(Log::default());
        let token = slots.vacant()?.owned(log.clone(), 3, Ends::Once);
        assert_eq!(slots.cancel_count(token), 3);
        run(complete(&mut slots, entry_user_data(token, 1), -5, 0));
        assert_eq!(log.0.borrow()[..], [Completion { res: -5, flags: 0, entry: 1, last: true }]);
        assert_eq!(slots.cancel_count(token), 0);
        Ok(())
    }

    #[test]
    fn an_inbox_stays_open_until_it_is_closed() -> Result<(), RingError> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let log = Rc::new(Log::default());
        let token = slots.vacant()?.inbox(log.clone());
        run(complete(&mut slots, token.0, 1, 0));
        run(complete(&mut slots, token.0, 2, 0));
        assert_eq!(slots.in_flight().0, 0, "the kernel owes it nothing");
        drop(slots.close_inbox(token));
        run(complete(&mut slots, token.0, 3, 0));
        assert_eq!((log.0.borrow().len(), Rc::strong_count(&log)), (2, 1));
        Ok(())
    }

    #[test]
    fn a_late_message_to_a_closed_inbox_never_completes_an_operation() -> Result<(), RingError> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let inbox = slots.vacant()?.inbox(Rc::new(Log::default()));
        drop(slots.close_inbox(inbox));
        // Where a generation of 24 bits would be that of the inbox again, and where one of 32 bits ends.
        for generation in [1, 1 << 24, LAST] {
            slots.slots[0].id = (generation * GENERATION) | UNUSED;
            let running = slots.vacant()?.operation(true);
            assert_eq!(running.0, generation << 24, "in the slot of the inbox");
            assert!(complete(&mut slots, inbox.0, 42, 0).is_empty());
            assert!(matches!(slots.poll(running, Waker::noop()), Polled::NeedsWaker));
            free(&mut slots, running);
        }
        Ok(())
    }

    #[test]
    fn a_slot_is_given_up_when_its_generations_are_used_up() -> Result<(), RingError> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let first = slots.vacant()?.operation(true);
        free(&mut slots, first);
        slots.slots[0].id = (LAST * GENERATION) | UNUSED;
        let last = slots.vacant()?.operation(true);
        assert_eq!(slots.cancel_count(last), 1);
        assert!(complete(&mut slots, entry_user_data(last, 126), 7, 0).is_empty());
        assert!(matches!(slots.poll(last, Waker::noop()), Polled::Ready(7, 0)));
        let next = slots.vacant()?.operation(true);
        assert_eq!(next, Token(1), "a new slot");
        assert!(complete(&mut slots, last.0, 8, 0).is_empty());
        assert_eq!((slots.cancel_count(last), slots.cancel_count(next)), (0, 1));
        assert_eq!(slots.in_flight(), (1, vec![next]));
        // Whatever a message from another ring claims to be for, the slot given up hears nothing.
        for user_data in [last.0, 0, UNUSED, (LAST * GENERATION) | UNUSED, IGNORED, 1 << 63] {
            assert!(complete(&mut slots, user_data, 9, 0).is_empty());
        }
        assert!(matches!(slots.slots[0].state, State::Free { next: END }));
        Ok(())
    }

    #[test]
    fn the_limit_counts_what_is_open_and_not_what_was_given_up() -> Result<(), RingError> {
        let mut slots = Slots::new(2)?;
        for _ in 0..5 {
            let (a, b) = (slots.vacant()?.operation(true), slots.vacant()?.inbox(Rc::new(Log::default())));
            assert_eq!(slots.vacant().err(), Some(RingError::TooManyInFlight));
            free(&mut slots, a);
            assert!(slots.vacant().is_ok());
            drop(slots.close_inbox(b));
            // The next use of each slot is its last one.
            slots.slots.iter_mut().filter(|slot| slot.id >> ENTRY_SHIFT == 1).for_each(|slot| slot.id |= LAST * GENERATION);
        }
        assert!(slots.retired >= 2);
        for wrong in [0, MAX_SLOTS + 1] {
            assert_eq!(Slots::new(wrong).err(), Some(RingError::InvalidMaxInFlight));
        }
        assert!(Slots::new(MAX_SLOTS).is_ok());
        Ok(())
    }

    #[test]
    fn free_slots_are_used_again_the_last_one_first() -> Result<(), RingError> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let [a, b, c] = [slots.vacant()?.operation(true), slots.vacant()?.operation(true), slots.vacant()?.operation(true)];
        [b, a, c].into_iter().for_each(|token| free(&mut slots, token));
        // Room that is not used stays.
        let _ = slots.vacant()?;
        for expected in [c, a, b] {
            let next = slots.vacant()?;
            assert_eq!(index(next.token().0), index(expected.0));
            assert_eq!(next.token().0, expected.0 + GENERATION, "an id of its own");
            next.operation(true);
        }
        assert_eq!(slots.vacant()?.token(), Token(3), "none was left");
        Ok(())
    }

    #[test]
    fn a_slot_that_is_not_in_use_has_an_id_that_nothing_names() -> Result<(), RingError> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let (used, unused) = (slots.vacant()?.operation(true), slots.vacant()?.token());
        free(&mut slots, used);
        for token in [used, unused, Token(used.0 + GENERATION), Token(slots.slots[0].id)] {
            assert!(complete(&mut slots, token.0, 1, 0).is_empty());
            assert!(matches!(slots.set_waker(token, Waker::noop().clone()), Stored::Refused(_)));
            assert!(matches!(slots.poll(token, Waker::noop()), Polled::Waiting));
            assert!(matches!(slots.abandon(token), Found::Lost));
        }
        // What the last use left behind is not seen by the next.
        let next = slots.vacant()?.operation(false);
        assert_eq!((index(next.0), slots.in_flight()), (index(used.0), (1, vec![])));
        assert!(matches!(slots.poll(next, Waker::noop()), Polled::NeedsWaker));
        assert!(matches!(slots.keep(next, data().0), Ok((State::Started, false))));
        run(complete(&mut slots, next.0, 0, 0));
        Ok(())
    }

    // Leaks on purpose, which miri reports.
    #[cfg_attr(miri, ignore)]
    #[test]
    fn closing_never_frees_what_the_kernel_may_use() -> Result<(), RingError> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let log = Rc::new(Log::default());
        let running = slots.vacant()?.operation(true);
        let (dropped, owned) = (slots.vacant()?.operation(true), slots.vacant()?.owned(log.clone(), 1, Ends::Each));
        let inbox = slots.vacant()?.inbox(log.clone());
        let (boxed, discarded, alive) = data();
        assert!(slots.keep(dropped, boxed).is_ok());
        assert_eq!(slots.in_flight(), (3, vec![running, dropped, owned]));
        let done = slots.vacant()?.operation(true);
        assert!(complete(&mut slots, done.0, 6, 0).is_empty());
        let let_go = slots.close();
        assert!(matches!(let_go[..], [State::Started, State::Inbox(_)]));
        drop(let_go);
        assert!(matches!(slots.close_inbox(inbox), State::Done));
        assert!(matches!(slots.poll(done, Waker::noop()), Polled::Ready(6, 0)), "a result that came is still there");
        assert!(matches!(slots.poll(running, Waker::noop()), Polled::Waiting));
        assert!(matches!(slots.abandon(running), Found::Lost));
        assert!(complete(&mut slots, running.0, 1, 0).is_empty());
        assert_eq!(slots.in_flight(), (0, vec![]));
        drop(slots);
        assert_eq!((discarded.get(), Rc::strong_count(&alive)), (None, 2), "leaked, not freed");
        assert_eq!(Rc::strong_count(&log), 2);
        Ok(())
    }
}
