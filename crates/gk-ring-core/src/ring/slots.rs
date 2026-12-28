//! The table of what is in flight, and what each completion means for it. No I/O and no foreign code: whatever may run code
//! of a caller (a waker, an owner, dropped data) is handed out as [`Work`], to be run once the table is not borrowed.

use std::{
    io,
    rc::Rc,
    task::{Poll, Waker},
};

use gk_ring_contracts::{
    completion::{Completion, Completions, Ends, F_MORE, more},
    work::{Abandoned, Work},
};

// `user_data`: the slot in bits 0..24, its generation in 24..56, the entry in 56..63. Bit 63 marks what belongs to no slot.
// A slot and generation are used together only once: a late completion or an old token never names something newer.
const GENERATION_SHIFT: u32 = 24;
const ENTRY_SHIFT: u32 = 56;
/// As many as there are numbers for.
const MAX_SLOTS: u32 = 1 << GENERATION_SHIFT;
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

/// The token of what is in slot `index` now.
fn token(index: u32, generation: u32) -> Token {
    Token(u64::from(generation) << GENERATION_SHIFT | u64::from(index))
}

/// The index of the slot `user_data` names.
fn index(user_data: u64) -> u32 {
    user_data as u32 % MAX_SLOTS
}

/// The `user_data` of entry number `entry` of `token`.
pub(super) fn entry_user_data(token: Token, entry: usize) -> u64 {
    debug_assert!(entry < MAX_ENTRIES);
    token.0 | (entry as u64) << ENTRY_SHIFT
}

/// What a slot is used for.
pub(super) enum State {
    Free,
    /// An operation whose future lives and was not polled yet. `first`: its first completion, while more follow.
    Started {
        first: Poll<(i32, u32)>,
        cancellable: bool,
    },
    /// An operation a task waits for.
    Running {
        waker: Waker,
        first: Poll<(i32, u32)>,
        cancellable: bool,
    },
    /// The kernel is done; the future has not looked yet.
    Done(i32, u32),
    /// The future was dropped before the kernel was done.
    Dropped {
        data: Box<dyn Abandoned>,
        first: Poll<(i32, u32)>,
        cancellable: bool,
    },
    /// Entries with an owner. `left`: last completions still to come.
    Owned {
        owner: Rc<dyn Completions>,
        entries: u8,
        left: u8,
    },
    Inbox(Rc<dyn Completions>),
    /// The ring closed while the kernel may still have used the operation: its data must never be freed.
    Lost,
}

struct Slot {
    generation: u32,
    /// The shutdown asked the kernel to cancel it.
    cancelled: bool,
    state: State,
}

/// What [`Slots::poll`] found.
pub(super) enum Polled {
    Ready(i32, u32),
    /// The task that asks is the one that will be woken.
    Waiting,
    /// Call [`Slots::set_waker`] with a clone of the waker, made while the table is not borrowed.
    NeedsWaker,
}

/// What [`Slots::abandon`] did with a dropped operation.
pub(super) enum Dropped {
    /// The data is in the table. `was` is to be dropped while the table is not borrowed, as a waker can be in it. `cancel` says
    /// whether a cancel makes sense.
    Kept { was: State, cancel: bool },
    /// The operation was done: discard its data with this result.
    Done(Box<dyn Abandoned>, i32, u32),
    /// The data must be leaked.
    Lost(Box<dyn Abandoned>),
}

/// Room for one more in the table: the only way to put something in. Asked for first, so that a refused owner is still the
/// caller's.
pub(super) struct Vacant<'a>(&'a mut Slots);

pub(super) struct Slots {
    slots: Vec<Slot>,
    free: Vec<u32>,
    /// How many slots are neither in use nor free, because their generations are used up.
    retired: usize,
    /// How many may be in use at once.
    limit: usize,
}

impl Slots {
    /// A table for at most `limit` at once.
    pub(super) fn new(limit: u32) -> io::Result<Self> {
        if !(1..=MAX_SLOTS).contains(&limit) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "max_in_flight must be between 1 and 2^24"));
        }
        Ok(Self { slots: Vec::new(), free: Vec::new(), retired: 0, limit: limit as usize })
    }

    /// Room for one more, or an error if as much is in use as may be.
    pub(super) fn vacant(&mut self) -> io::Result<Vacant<'_>> {
        let in_use = self.slots.len() - self.free.len() - self.retired;
        if in_use < self.limit && (!self.free.is_empty() || self.slots.len() < MAX_SLOTS as usize) {
            Ok(Vacant(self))
        } else {
            Err(io::Error::new(io::ErrorKind::OutOfMemory, "too much is in flight on the io_uring ring"))
        }
    }

    /// The slot `user_data` names, if it still means the same thing.
    // OPTION: an old token or a late completion names no slot, and a stand-in for one could be written to by mistake.
    fn get(&mut self, user_data: u64) -> Option<&mut Slot> {
        if user_data >> 63 != 0 {
            return None;
        }
        let generation = (user_data >> GENERATION_SHIFT) as u32;
        self.slots.get_mut(index(user_data) as usize).filter(|slot| slot.generation == generation && !matches!(slot.state, State::Free))
    }

    /// Free the slot of `token` and hand out its state.
    fn release(&mut self, token: Token) -> State {
        let index = index(token.0);
        let slot = &mut self.slots[index as usize];
        // A slot whose generations are used up is never used again.
        if let Some(next) = slot.generation.checked_add(1) {
            slot.generation = next;
            self.free.push(index);
        } else {
            self.retired += 1;
        }
        std::mem::replace(&mut slot.state, State::Free)
    }

    /// Take back what was inserted for entries that never reached the queue. The caller drops what it gets, with an owner in it,
    /// once the table is not borrowed.
    pub(super) fn withdraw(&mut self, token: Token) -> State {
        if self.get(token.0).is_some() { self.release(token) } else { State::Free }
    }

    /// Close an inbox. What it hands out, with the owner in it, is to be dropped once the table is not borrowed.
    pub(super) fn close_inbox(&mut self, token: Token) -> State {
        match self.get(token.0) {
            Some(Slot { state: State::Inbox(_), .. }) => self.release(token),
            _ => State::Free,
        }
    }

    /// A completion arrived. What it leaves to do, if anything, goes to `queue`.
    pub(super) fn complete(&mut self, user_data: u64, res: i32, flags: u32, queue: impl FnOnce(Work)) {
        let Some(slot) = self.get(user_data) else { return };
        let more = more(flags);
        match &mut slot.state {
            State::Started { first, .. } | State::Running { first, .. } | State::Dropped { first, .. } if more => {
                if first.is_pending() {
                    *first = Poll::Ready((res, flags & !F_MORE));
                }
            }
            State::Started { first, .. } | State::Running { first, .. } => {
                let (res, flags) = earliest(*first, (res, flags));
                if let State::Running { waker, .. } = std::mem::replace(&mut slot.state, State::Done(res, flags)) {
                    queue(Work::Wake(waker, res));
                }
            }
            State::Dropped { first, .. } => {
                let (res, flags) = earliest(*first, (res, flags));
                // Always: it is the state matched here.
                if let State::Dropped { data, .. } = self.release(Token(user_data)) {
                    queue(Work::Discard(data, res, flags));
                }
            }
            State::Owned { owner, left, .. } => {
                *left -= u8::from(!more);
                let last = *left == 0;
                let completion = Completion { res, flags, entry: (user_data >> ENTRY_SHIFT) as u8, last };
                if !last {
                    queue(Work::Deliver(owner.clone(), completion));
                } else if let State::Owned { owner, .. } = self.release(Token(user_data)) {
                    queue(Work::Deliver(owner, completion));
                }
            }
            State::Inbox(owner) => queue(Work::Deliver(owner.clone(), Completion { res, flags, entry: 0, last: false })),
            // The kernel posts nothing after the last completion.
            State::Done(..) | State::Lost | State::Free => {}
        }
    }

    /// The future of an operation asks for its result, which frees the slot.
    pub(super) fn poll(&mut self, token: Token, waker: &Waker) -> Polled {
        match self.get(token.0).map(|slot| &slot.state) {
            Some(&State::Done(res, flags)) => {
                self.release(token);
                Polled::Ready(res, flags)
            }
            Some(State::Running { waker: known, .. }) if known.will_wake(waker) => Polled::Waiting,
            Some(State::Started { .. } | State::Running { .. }) => Polled::NeedsWaker,
            // `Lost`: the buffer can never be handed back, so there is no result.
            _ => Polled::Waiting,
        }
    }

    /// Store the waker of an operation. Hands out the state it had, to be dropped while the table is not borrowed, as a waker can
    /// be in it. `Err` if it completed meanwhile, and its result is there to poll.
    pub(super) fn set_waker(&mut self, token: Token, new: Waker) -> Result<State, Waker> {
        let Some(slot) = self.get(token.0) else { return Err(new) };
        let (State::Started { first, cancellable } | State::Running { first, cancellable, .. }) = slot.state else { return Err(new) };
        Ok(std::mem::replace(&mut slot.state, State::Running { waker: new, first, cancellable }))
    }

    /// The future of an operation is dropped.
    pub(super) fn abandon(&mut self, token: Token, data: Box<dyn Abandoned>) -> Dropped {
        let Some(slot) = self.get(token.0) else {
            return Dropped::Lost(data);
        };
        match slot.state {
            State::Done(res, flags) => {
                self.release(token);
                Dropped::Done(data, res, flags)
            }
            State::Started { first, cancellable } | State::Running { first, cancellable, .. } => {
                let was = std::mem::replace(&mut slot.state, State::Dropped { data, first, cancellable });
                // With a first completion the work is done and only the release of the memory is awaited.
                Dropped::Kept { was, cancel: cancellable && first.is_pending() }
            }
            _ => Dropped::Lost(data),
        }
    }

    /// How many entries of `token` a cancel has to name; 0 if there is nothing to cancel.
    pub(super) fn cancel_count(&mut self, token: Token) -> u8 {
        match self.get(token.0).map(|slot| &slot.state) {
            Some(State::Started { .. } | State::Running { .. } | State::Dropped { .. }) => 1,
            Some(State::Owned { entries, .. }) => *entries,
            _ => 0,
        }
    }

    /// For the shutdown: how many the kernel still uses, and those that were not cancelled yet.
    pub(super) fn in_flight(&self) -> (usize, Vec<Token>) {
        let (mut count, mut cancel) = (0, Vec::new());
        for (index, slot) in (0..).zip(&self.slots) {
            let cancellable = match slot.state {
                State::Started { cancellable, .. } | State::Running { cancellable, .. } | State::Dropped { cancellable, .. } => cancellable,
                State::Owned { .. } => true,
                _ => continue,
            };
            count += 1;
            if cancellable && !slot.cancelled {
                cancel.push(token(index, slot.generation));
            }
        }
        (count, cancel)
    }

    pub(super) fn mark_cancelled(&mut self, token: Token) {
        if let Some(slot) = self.get(token.0) {
            slot.cancelled = true;
        }
    }

    /// The ring closes. Data the kernel may still use is leaked. Returns what is to be dropped once the table is not
    /// borrowed.
    pub(super) fn close(&mut self) -> (Vec<Rc<dyn Completions>>, Vec<Waker>) {
        let (mut owners, mut wakers) = (Vec::new(), Vec::new());
        for slot in &mut self.slots {
            match std::mem::replace(&mut slot.state, State::Lost) {
                State::Started { .. } => {}
                State::Running { waker, .. } => wakers.push(waker),
                State::Dropped { data, .. } => std::mem::forget(data),
                State::Owned { owner, .. } => std::mem::forget(owner),
                State::Inbox(owner) => owners.push(owner),
                State::Lost => {}
                keep @ (State::Done(..) | State::Free) => slot.state = keep,
            }
        }
        (owners, wakers)
    }
}

/// The result of an operation: its first completion, or this last one if none came before.
fn earliest(first: Poll<(i32, u32)>, last: (i32, u32)) -> (i32, u32) {
    match first {
        Poll::Ready(first) => first,
        Poll::Pending => last,
    }
}

impl Vacant<'_> {
    pub(super) fn operation(self, cancellable: bool) -> Token {
        self.fill(State::Started { first: Poll::Pending, cancellable })
    }

    pub(super) fn owned(self, owner: Rc<dyn Completions>, entries: u8, ends: Ends) -> Token {
        let left = match ends {
            Ends::Each => entries,
            Ends::Once => 1,
        };
        self.fill(State::Owned { owner, entries, left })
    }

    pub(super) fn inbox(self, owner: Rc<dyn Completions>) -> Token {
        self.fill(State::Inbox(owner))
    }

    fn fill(self, state: State) -> Token {
        let Self(Slots { slots, free, .. }) = self;
        // UNWRAP: does not panic. Without a free slot, a new one is made; `Vacant` is the proof that there may be one more.
        let index = free.pop().unwrap_or_else(|| {
            slots.push(Slot { generation: 0, cancelled: false, state: State::Free });
            slots.len() as u32 - 1
        });
        let slot = &mut slots[index as usize];
        slot.cancelled = false;
        slot.state = state;
        token(index, slot.generation)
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

    #[test]
    fn a_result_is_handed_out_once_and_wakes_the_last_task_that_asked() -> io::Result<()> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let token = slots.vacant()?.operation(true);
        let (first, second) = (Arc::new(Count::default()), Arc::new(Count::default()));
        let (a, b) = (Waker::from(first.clone()), Waker::from(second.clone()));
        assert!(matches!(slots.poll(token, &a), Polled::NeedsWaker));
        assert!(matches!(slots.set_waker(token, a.clone()), Ok(State::Started { .. })));
        // `will_wake` is best effort: miri makes it say no even here.
        assert_eq!(matches!(slots.poll(token, &a), Polled::Waiting), a.clone().will_wake(&a));
        assert!(matches!(slots.poll(token, &b), Polled::NeedsWaker));
        assert_eq!(Arc::strong_count(&first), 3, "one here, one in `a`, one stored");
        assert!(matches!(slots.set_waker(token, b.clone()), Ok(State::Running { .. })));
        assert_eq!(Arc::strong_count(&first), 2, "the replaced waker is handed out");
        let Some(Work::Wake(woken, 7)) = complete(&mut slots, token.0, 7, 0).pop() else { panic!("no wake") };
        woken.wake();
        assert_eq!((first.0.load(Relaxed), second.0.load(Relaxed)), (0, 1));
        assert!(slots.set_waker(token, a.clone()).is_err());
        assert!(matches!(slots.poll(token, &b), Polled::Ready(7, 0)));
        assert_eq!(slots.cancel_count(token), 0);
        Ok(())
    }

    #[test]
    fn the_first_result_counts_and_the_last_completion_ends() -> io::Result<()> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let token = slots.vacant()?.operation(true);
        assert!(complete(&mut slots, token.0, 100, MORE).is_empty());
        assert!(matches!(slots.poll(token, Waker::noop()), Polled::NeedsWaker));
        assert!(complete(&mut slots, token.0, 0, 0).is_empty());
        assert!(matches!(slots.poll(token, Waker::noop()), Polled::Ready(100, 0)));
        Ok(())
    }

    #[test]
    fn dropped_data_lives_until_the_last_completion() -> io::Result<()> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let token = slots.vacant()?.operation(true);
        let (boxed, discarded, alive) = data();
        assert!(matches!(slots.abandon(token, boxed), Dropped::Kept { was: State::Started { .. }, cancel: true }));
        run(complete(&mut slots, token.0, 5, MORE));
        assert_eq!((discarded.get(), Rc::strong_count(&alive)), (None, 2));
        run(complete(&mut slots, token.0, 0, 0));
        assert_eq!((discarded.get(), Rc::strong_count(&alive)), (Some(5), 1));
        Ok(())
    }

    #[test]
    fn dropping_says_when_a_cancel_makes_sense() -> io::Result<()> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let never = slots.vacant()?.operation(false);
        assert!(matches!(slots.abandon(never, data().0), Dropped::Kept { cancel: false, .. }));
        let half = slots.vacant()?.operation(true);
        assert!(complete(&mut slots, half.0, 1, MORE).is_empty());
        assert!(matches!(slots.abandon(half, data().0), Dropped::Kept { cancel: false, .. }));
        let done = slots.vacant()?.operation(true);
        assert!(complete(&mut slots, done.0, -9, 0).is_empty());
        assert!(matches!(slots.abandon(done, data().0), Dropped::Done(_, -9, 0)));
        run(complete(&mut slots, never.0, 0, 0));
        run(complete(&mut slots, half.0, 0, 0));
        Ok(())
    }

    #[test]
    fn a_stale_token_reaches_nothing() -> io::Result<()> {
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
    fn an_owner_hears_of_every_completion_and_of_the_last_one() -> io::Result<()> {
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
    fn a_quiet_chain_ends_with_its_one_completion() -> io::Result<()> {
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
    fn an_inbox_stays_open_until_it_is_closed() -> io::Result<()> {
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
    fn a_late_message_to_a_closed_inbox_never_completes_an_operation() -> io::Result<()> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let inbox = slots.vacant()?.inbox(Rc::new(Log::default()));
        drop(slots.close_inbox(inbox));
        // Where a generation of 24 bits would be that of the inbox again, and where one of 32 bits ends.
        for generation in [1, 1 << 24, u32::MAX] {
            slots.slots[0].generation = generation;
            let running = slots.vacant()?.operation(true);
            assert_eq!(running.0, u64::from(generation) << 24, "in the slot of the inbox");
            assert!(complete(&mut slots, inbox.0, 42, 0).is_empty());
            assert!(matches!(slots.poll(running, Waker::noop()), Polled::NeedsWaker));
            slots.withdraw(running);
        }
        Ok(())
    }

    #[test]
    fn a_slot_is_given_up_when_its_generations_are_used_up() -> io::Result<()> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        slots.vacant()?.operation(true);
        slots.slots[0].generation = u32::MAX;
        let last = token(0, u32::MAX);
        assert_eq!(slots.cancel_count(last), 1);
        assert!(complete(&mut slots, entry_user_data(last, 126), 7, 0).is_empty());
        assert!(matches!(slots.poll(last, Waker::noop()), Polled::Ready(7, 0)));
        let next = slots.vacant()?.operation(true);
        assert_eq!(next, token(1, 0), "a new slot");
        assert!(complete(&mut slots, last.0, 8, 0).is_empty());
        assert_eq!((slots.cancel_count(last), slots.cancel_count(next)), (0, 1));
        assert_eq!(slots.in_flight(), (1, vec![next]));
        Ok(())
    }

    #[test]
    fn the_limit_counts_what_is_open_and_not_what_was_given_up() -> io::Result<()> {
        let mut slots = Slots::new(2)?;
        for _ in 0..5 {
            let (a, b) = (slots.vacant()?.operation(true), slots.vacant()?.inbox(Rc::new(Log::default())));
            assert_eq!(slots.vacant().err().map(|error| error.kind()), Some(io::ErrorKind::OutOfMemory));
            slots.withdraw(a);
            assert!(slots.vacant().is_ok());
            drop(slots.close_inbox(b));
            // The next use of each slot is its last one.
            slots.slots.iter_mut().for_each(|slot| slot.generation = u32::MAX);
        }
        assert!(slots.retired >= 2);
        for wrong in [0, MAX_SLOTS + 1] {
            assert_eq!(Slots::new(wrong).err().map(|error| error.kind()), Some(io::ErrorKind::InvalidInput));
        }
        assert!(Slots::new(MAX_SLOTS).is_ok());
        Ok(())
    }

    // Leaks on purpose, which miri reports.
    #[cfg_attr(miri, ignore)]
    #[test]
    fn closing_never_frees_what_the_kernel_may_use() -> io::Result<()> {
        let mut slots = Slots::new(MAX_SLOTS)?;
        let log = Rc::new(Log::default());
        let running = slots.vacant()?.operation(true);
        let (dropped, owned) = (slots.vacant()?.operation(true), slots.vacant()?.owned(log.clone(), 1, Ends::Each));
        let inbox = slots.vacant()?.inbox(log.clone());
        let (boxed, discarded, alive) = data();
        slots.abandon(dropped, boxed);
        assert_eq!(slots.in_flight(), (3, vec![running, dropped, owned]));
        let (owners, wakers) = slots.close();
        assert_eq!((owners.len(), wakers.len()), (1, 0));
        drop(owners);
        assert!(matches!(slots.close_inbox(inbox), State::Free));
        assert!(matches!(slots.poll(running, Waker::noop()), Polled::Waiting));
        let (late, _, late_alive) = data();
        let Dropped::Lost(late) = slots.abandon(running, late) else { panic!("not lost") };
        drop(late);
        drop(slots);
        assert_eq!((discarded.get(), Rc::strong_count(&alive)), (None, 2), "leaked, not freed");
        assert_eq!((Rc::strong_count(&log), Rc::strong_count(&late_alive)), (2, 1));
        Ok(())
    }
}
