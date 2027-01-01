//! The table of what is in flight, and what each completion means for it. No I/O and no foreign code: whatever may run code
//! of a caller (a waker, an owner, dropped data) is handed out, to be run once the table is not borrowed.
//!
//! The table is one array that is made with the ring and never grows or moves. All `unsafe` rests on three things:
//! - `Slots::first` points to `Slots::mask + 1` slots, a power of two, from `new` to `drop`. So any number `& mask` is a slot.
//! - The [`State`] of a slot says which field of its [`Held`] is there. The two change together.
//! - Who takes a value out of a [`Held`] changes the state at once, so that it is taken once.

use std::{mem::ManuallyDrop, ptr, ptr::NonNull, rc::Rc, task::Waker};

use gatotkaca_iouring_contracts::{
    completion::{Completion, Completions, Ends, F_MORE, more},
    errors::RingError,
    work::{Abandoned, Missed, Reaped, Work},
};

// An id is the number of the slot in its lowest bits, as many as the table needs, and the generation of the slot in the rest of
// the bits 0..56. `user_data` is the id with the number of the entry in 56..63. Bit 63 marks what belongs to no slot. A slot and
// generation are used together only once: a late completion or an old token never names something newer.
const ENTRY_SHIFT: u32 = 56;
/// What is left of a `user_data` without the number of its entry: an id, or something with bit 63 that is none.
const ID: u64 = !(0x7f << ENTRY_SHIFT);
/// The bit in the id of a slot that is not in use. It lies outside [`ID`], so no `user_data` names such a slot. It is also where
/// the last generation of a slot overflows to.
const UNUSED: u64 = 1 << ENTRY_SHIFT;
/// The most entries that can be started together. The last number is left out, so that no `user_data` is `u64::MAX`.
pub(super) const MAX_ENTRIES: usize = 127;
/// The bit in the `user_data` of a cancel, next to the id of what it cancels: its answer tells whether the kernel found that.
const ANSWER: u64 = 1 << 63;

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

/// The `user_data` of entry number `entry` of `token`.
#[inline]
pub(super) fn entry_user_data(token: Token, entry: usize) -> u64 {
    debug_assert!(entry < MAX_ENTRIES);
    token.0 | (entry as u64) << ENTRY_SHIFT
}

/// The `user_data` of every cancel for `token`.
#[inline]
pub(super) fn cancel_user_data(token: Token) -> u64 {
    token.0 | ANSWER
}

/// What a slot is used for, and so which field of its [`Held`] is there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
    /// Not in use: `next`.
    Free,
    /// An operation whose future lives and was not polled yet: nothing.
    Started,
    /// An operation a task waits for: `waker`.
    Waiting,
    /// The kernel is done; the future has not looked yet: nothing.
    Done,
    /// The future was dropped before the kernel was done: its `data`.
    Dropped,
    /// An operation whose result nobody waits for at the moment: `owner`, who has the operation.
    Aside,
    /// Entries with an owner: `owner`.
    Owned,
    /// An address for messages: `owner`.
    Inbox,
}

/// What a slot holds, by its [`State`].
union Held {
    nothing: (),
    /// The next of the free slots, null after the last.
    next: *mut Slot,
    waker: ManuallyDrop<Waker>,
    data: ManuallyDrop<Box<dyn Abandoned>>,
    owner: ManuallyDrop<Rc<dyn Completions>>,
}

struct Slot {
    /// The id of what is in the slot. While it is not in use, the id it has next with the bit [`UNUSED`].
    id: u64,
    held: Held,
    /// The result and flags of an operation: of its first completion.
    res: i32,
    flags: u32,
    state: State,
    /// The first completion of an operation came. More follow, unless it is done.
    has_result: bool,
    /// Whether dropping the future or the ring asks the kernel to stop it.
    cancellable: bool,
    /// The shutdown asked the kernel to cancel it.
    cancelled: bool,
    /// A cancel did not find it.
    missed: bool,
    /// Of [`State::Owned`]: how many entries there are, and how many last completions are still to come.
    entries: u8,
    left: u8,
}

/// What [`Slots::poll`] found.
pub(super) enum Polled {
    Ready(i32, u32),
    /// The task that asks is the one that will be woken.
    Waiting,
    /// Call [`Slots::set_waker`] with a clone of the waker, made while the table is not borrowed.
    NeedsWaker,
    /// The ring closed while the kernel may still have used the operation: no result comes any more.
    Lost,
}

/// What [`Slots::set_waker`] did.
pub(super) enum Stored {
    First,
    /// The waker that was there before.
    Replaced(#[expect(dead_code, reason = "only dropped")] Waker),
    /// The operation completed meanwhile, and its result is there to poll.
    Refused(#[expect(dead_code, reason = "only dropped")] Waker),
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

/// What became of an operation that was handed over ([`Slots::hand_over`]).
pub(super) enum HandedOver {
    /// The owner is in the slot now. The waker that was there is to be dropped once the table is not borrowed.
    InFlight(LetGo),
    /// The kernel was done already, and the slot is free again.
    Done(i32, u32),
    /// The ring closed while the kernel may still have used the operation: it must never be freed.
    Lost,
}

/// What a slot held and holds no more, to be dropped once the table is not borrowed.
pub(super) enum LetGo {
    Nothing,
    Waker(#[expect(dead_code, reason = "only dropped")] Waker),
    Owner(#[expect(dead_code, reason = "only dropped")] Rc<dyn Completions>),
}

/// A free slot: the only way to put something in. Asked for before the entries are queued, and filled after, so that nothing has
/// to be taken back.
#[must_use = "without a slot nobody hears of the completions"]
pub(super) struct Vacant<'a> {
    /// `free` is not null.
    slots: &'a mut Slots,
}

pub(super) struct Slots {
    first: NonNull<Slot>,
    /// One less than there are slots.
    mask: u64,
    /// The first of the free slots, null if there is none. The one used last comes first.
    free: *mut Slot,
}

impl Slots {
    /// A table of `count` slots, rounded up to a power of two, as the kernel does with its queues.
    pub(super) fn new(count: u32) -> Self {
        let mask = u64::from(count.next_power_of_two()) - 1;
        let slot = |index| Slot {
            id: index | UNUSED,
            held: Held { nothing: () },
            res: 0,
            flags: 0,
            state: State::Free,
            has_result: false,
            cancellable: false,
            cancelled: false,
            missed: false,
            entries: 0,
            left: 0,
        };
        let table: Box<[Slot]> = (0..=mask).map(slot).collect();
        let mut this = Self { first: NonNull::from(Box::leak(table)).cast(), mask, free: ptr::null_mut() };
        for index in (0..=mask).rev() {
            let slot = this.at(index);
            // SAFETY: `at` points to a slot, and nothing else refers to it.
            unsafe { (*slot).held.next = this.free };
            this.free = slot;
        }
        this
    }

    /// The slot with the number in `id`, whatever else is in it. It is always one of the table.
    #[inline]
    fn at(&self, id: u64) -> *mut Slot {
        // SAFETY: at most `mask`, which is within the table.
        unsafe { self.first.as_ptr().add((id & self.mask) as usize) }
    }

    /// Every slot.
    fn all(&self) -> &[Slot] {
        // SAFETY: the table, which is not written to while it is borrowed here.
        unsafe { std::slice::from_raw_parts(self.first.as_ptr(), self.mask as usize + 1) }
    }

    /// A free slot, or an error if there is none.
    #[inline]
    pub(super) fn vacant(&mut self) -> Result<Vacant<'_>, RingError> {
        if self.free.is_null() { Err(RingError::TooManyInFlight) } else { Ok(Vacant { slots: self }) }
    }

    /// How many slots are free, counted up to `at_most`.
    pub(super) fn free(&self, at_most: usize) -> usize {
        let mut slot = self.free;
        for count in 0..at_most {
            if slot.is_null() {
                return count;
            }
            // SAFETY: a slot in the list is free, and then `next` is there.
            slot = unsafe { (*slot).held.next };
        }
        at_most
    }

    /// The slot that `id` names, if it still means the same thing.
    // OPTION: an old token or a late completion names no slot, and a stand-in for one could be written to by mistake.
    #[inline]
    fn get(&mut self, id: u64) -> Option<&mut Slot> {
        // SAFETY: `at` points to a slot, and it is borrowed as long as the table is.
        let slot = unsafe { &mut *self.at(id) };
        if slot.id == id { Some(slot) } else { None }
    }

    /// Free the slot of `id`, which is in use. What it held was taken out before, or is leaked.
    #[inline]
    fn release(&mut self, id: u64) {
        let slot = self.at(id);
        let next = id + self.mask + 1;
        // SAFETY: `at` points to a slot, and nothing else refers to it.
        let used = unsafe { &mut *slot };
        used.id = next | UNUSED;
        used.state = State::Free;
        if next & UNUSED == 0 {
            used.held.next = self.free;
            self.free = slot;
        } else {
            // Its generations are used up: it stays out of the list and is never used again.
            used.held.next = ptr::null_mut();
        }
    }

    /// Close an inbox. What it hands out, with the owner in it, is to be dropped once the table is not borrowed.
    pub(super) fn close_inbox(&mut self, token: Token) -> LetGo {
        match self.get(token.0) {
            Some(slot) if slot.state == State::Inbox => {
                // SAFETY: an inbox holds its owner, and the slot is freed next.
                let owner = unsafe { slot.take_owner() };
                self.release(token.0);
                LetGo::Owner(owner)
            }
            _ => LetGo::Nothing,
        }
    }

    /// Whether `token` names an inbox that is open.
    pub(super) fn is_inbox(&mut self, token: Token) -> bool {
        self.get(token.0).is_some_and(|slot| slot.state == State::Inbox)
    }

    /// A completion arrived. Returns what it leaves to do.
    #[inline]
    pub(super) fn complete(&mut self, user_data: u64, res: i32, flags: u32) -> Reaped {
        let id = user_data & ID;
        let Some(slot) = self.get(id) else { return self.answered(user_data, res) };
        let more = more(flags);
        // First what is ordinary: the one completion of an operation a task waits for.
        if slot.state == State::Waiting && !more {
            let (res, _) = slot.first_result(res, flags);
            slot.state = State::Done;
            // SAFETY: the state was `Waiting`, and is not any more.
            return Reaped::Work(Work::Wake(unsafe { ManuallyDrop::take(&mut slot.held.waker) }, res));
        }
        match slot.state {
            State::Started | State::Waiting | State::Dropped => {
                let (res, flags) = slot.first_result(res, flags);
                if more {
                    return Reaped::Nothing;
                }
                if slot.state != State::Dropped {
                    slot.state = State::Done;
                    return Reaped::Nothing;
                }
                // SAFETY: by the state the data is there, and the slot is freed next.
                let data = unsafe { ManuallyDrop::take(&mut slot.held.data) };
                self.release(id);
                Reaped::Work(Work::Discard(data, res, flags))
            }
            State::Aside => {
                let (res, flags) = slot.first_result(res, flags);
                if more {
                    return Reaped::Nothing;
                }
                // SAFETY: by the state the owner is there, and the slot is freed next.
                let owner = unsafe { slot.take_owner() };
                self.release(id);
                Reaped::Work(Work::Deliver(owner, Completion { res, flags, entry: 0, last: true }))
            }
            State::Owned => {
                slot.left -= u8::from(!more);
                let last = slot.left == 0;
                let completion = Completion { res, flags, entry: (user_data >> ENTRY_SHIFT) as u8, last };
                if !last {
                    // SAFETY: by the state the owner is there.
                    return Reaped::Work(Work::Deliver(unsafe { slot.share_owner() }, completion));
                }
                // SAFETY: by the state the owner is there, and the slot is freed next.
                let owner = unsafe { slot.take_owner() };
                self.release(id);
                Reaped::Work(Work::Deliver(owner, completion))
            }
            State::Inbox => {
                // SAFETY: by the state the owner is there.
                let owner = unsafe { slot.share_owner() };
                Reaped::Work(Work::Deliver(owner, Completion { res, flags, entry: 0, last: false }))
            }
            // The kernel posts nothing after the last completion.
            State::Done | State::Free => Reaped::Nothing,
        }
    }

    /// A completion arrived that is for no slot. If it is the answer to a cancel that stopped nothing, although its target is in
    /// flight, there is something to do: an entry of a chain can only be found once it began, and a multishot timeout not while it goes off.
    #[cold]
    fn answered(&mut self, user_data: u64, res: i32) -> Reaped {
        if user_data & ANSWER == 0 || ![-libc::ENOENT, -libc::EALREADY].contains(&res) {
            return Reaped::Nothing;
        }
        let id = user_data & !ANSWER;
        match self.get(id) {
            // `EALREADY` says that it is just at work. Then an operation ends, but a multishot timeout that is going off on another core goes on.
            Some(slot) if slot.can_be_cancelled() && (res == -libc::ENOENT || slot.state == State::Owned) => {
                let again = std::mem::replace(&mut slot.missed, true);
                Reaped::Cancel(id, if again { Missed::Again } else { Missed::First })
            }
            _ => Reaped::Nothing,
        }
    }

    /// The future of an operation asks for its result, which frees the slot.
    #[inline]
    pub(super) fn poll(&mut self, token: Token, waker: &Waker) -> Polled {
        // There is no result of what was in flight when the ring closed: what the kernel may use can never be handed back.
        let Some(slot) = self.get(token.0) else { return Polled::Lost };
        match slot.state {
            State::Done => {
                let (res, flags) = (slot.res, slot.flags);
                self.release(token.0);
                Polled::Ready(res, flags)
            }
            // SAFETY: by the state the waker is there.
            State::Waiting if unsafe { &slot.held.waker }.will_wake(waker) => Polled::Waiting,
            _ => Polled::NeedsWaker,
        }
    }

    /// Store the waker of an operation. A waker that comes back is to be dropped while the table is not borrowed.
    #[inline]
    pub(super) fn set_waker(&mut self, token: Token, new: Waker) -> Stored {
        match self.get(token.0) {
            Some(slot) if slot.state == State::Started => {
                slot.held.waker = ManuallyDrop::new(new);
                slot.state = State::Waiting;
                Stored::First
            }
            Some(slot) if slot.state == State::Waiting => {
                // SAFETY: by the state the waker is there. Another takes its place.
                let old = unsafe { ManuallyDrop::take(&mut slot.held.waker) };
                slot.held.waker = ManuallyDrop::new(new);
                Stored::Replaced(old)
            }
            _ => Stored::Refused(new),
        }
    }

    /// The future of an operation is dropped. If the operation is done, this frees the slot.
    pub(super) fn abandon(&mut self, token: Token) -> Found {
        match self.get(token.0) {
            Some(slot) if slot.state == State::Done => {
                let (res, flags) = (slot.res, slot.flags);
                self.release(token.0);
                Found::Done(res, flags)
            }
            Some(_) => Found::InFlight,
            None => Found::Lost,
        }
    }

    /// Keep the data of an operation whose future is dropped, until the kernel is done. Hands out the waker it had, to be dropped
    /// while the table is not borrowed, and whether a cancel makes sense. `Err` if it is not in flight.
    pub(super) fn keep(&mut self, token: Token, data: Box<dyn Abandoned>) -> Result<(LetGo, bool), Box<dyn Abandoned>> {
        match self.get(token.0) {
            Some(slot) if matches!(slot.state, State::Started | State::Waiting) => {
                let was = slot.take_waker();
                slot.held.data = ManuallyDrop::new(data);
                slot.state = State::Dropped;
                // With a result the work is done, and only the release of the memory is awaited.
                Ok((was, slot.cancellable && !slot.has_result))
            }
            _ => Err(data),
        }
    }

    /// Nobody waits for the result of an operation at the moment. From now on `owner` is told once the kernel is done, and the slot is free then.
    pub(super) fn hand_over(&mut self, token: Token, owner: Rc<dyn Completions>) -> HandedOver {
        match self.get(token.0) {
            Some(slot) if matches!(slot.state, State::Started | State::Waiting) => {
                let was = slot.take_waker();
                slot.held.owner = ManuallyDrop::new(owner);
                slot.state = State::Aside;
                HandedOver::InFlight(was)
            }
            Some(slot) if slot.state == State::Done => {
                let (res, flags) = (slot.res, slot.flags);
                self.release(token.0);
                HandedOver::Done(res, flags)
            }
            _ => HandedOver::Lost,
        }
    }

    /// Somebody waits again for an operation that was handed over. Returns the owner, to be dropped once the table is not borrowed, or nothing if
    /// the kernel is done: then the owner was told, or will be.
    pub(super) fn take_back(&mut self, token: Token) -> LetGo {
        match self.get(token.0) {
            Some(slot) if slot.state == State::Aside => {
                // SAFETY: by the state the owner is there, and that changes next.
                let owner = unsafe { slot.take_owner() };
                slot.state = State::Started;
                LetGo::Owner(owner)
            }
            _ => LetGo::Nothing,
        }
    }

    /// How many entries of `token` a cancel has to name; 0 if there is nothing to cancel.
    pub(super) fn cancel_count(&mut self, token: Token) -> u8 {
        match self.get(token.0) {
            Some(slot) => slot.in_kernel(),
            None => 0,
        }
    }

    /// For the shutdown: how many the kernel still uses, and those that were not cancelled yet.
    pub(super) fn in_flight(&self) -> (usize, Vec<Token>) {
        let (mut count, mut cancel) = (0, Vec::new());
        for slot in self.all().iter().filter(|slot| slot.in_kernel() > 0) {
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

    /// The ring closes. Data the kernel may still use is leaked, and a future that waits for it finds nothing any more. Returns what that
    /// leaves to do once the table is not borrowed: wake who waited for an operation, and tell the owners.
    pub(super) fn close(&mut self) -> Vec<Work> {
        let mut work = Vec::new();
        for index in 0..=self.mask {
            // SAFETY: `at` points to a slot, and nothing else refers to it.
            let slot = unsafe { &mut *self.at(index) };
            match slot.state {
                State::Free | State::Done => continue,
                // SAFETY: by the state the waker is there, and the state changes below.
                State::Waiting => work.push(Work::Lost(unsafe { ManuallyDrop::take(&mut slot.held.waker) })),
                // SAFETY: an inbox holds its owner, and the state changes below.
                State::Inbox => work.push(Work::Close(unsafe { slot.take_owner() })),
                // The kernel may still use what these hold: it stays there and is never dropped. The owner hears of the end through a reference
                // of its own.
                // SAFETY: by the state the owner is there.
                State::Aside | State::Owned => work.push(Work::Close(unsafe { slot.share_owner() })),
                State::Started | State::Dropped => {}
            }
            // Without an id nothing reaches the slot, and outside the list of free ones it is never used again.
            slot.id |= UNUSED;
            slot.state = State::Free;
            slot.held.next = ptr::null_mut();
        }
        work
    }
}

impl Drop for Slots {
    fn drop(&mut self) {
        // Nothing is left in a table that was closed, as that of a ring is.
        drop(self.close());
        // SAFETY: the table that `new` leaked, which nothing refers to any more. A slot has no code to drop.
        drop(unsafe { Box::from_raw(ptr::slice_from_raw_parts_mut(self.first.as_ptr(), self.mask as usize + 1)) });
    }
}

impl Slot {
    /// Note the result of a completion, unless there is one: the first one counts. Returns the one that counts.
    #[inline]
    fn first_result(&mut self, res: i32, flags: u32) -> (i32, u32) {
        if !self.has_result {
            (self.res, self.flags, self.has_result) = (res, flags & !F_MORE, true);
        }
        (self.res, self.flags)
    }

    /// Take the waker out, if there is one.
    fn take_waker(&mut self) -> LetGo {
        if self.state != State::Waiting {
            return LetGo::Nothing;
        }
        self.state = State::Started;
        // SAFETY: the state was `Waiting`, and is not any more.
        LetGo::Waker(unsafe { ManuallyDrop::take(&mut self.held.waker) })
    }

    /// Take the owner out.
    ///
    /// # Safety
    /// The state is `Aside`, `Owned` or `Inbox`, and the caller changes it before anything else looks at it.
    #[inline]
    unsafe fn take_owner(&mut self) -> Rc<dyn Completions> {
        // SAFETY: the caller's promise.
        unsafe { ManuallyDrop::take(&mut self.held.owner) }
    }

    /// The owner, once more.
    ///
    /// # Safety
    /// The state is `Aside`, `Owned` or `Inbox`.
    #[inline]
    unsafe fn share_owner(&self) -> Rc<dyn Completions> {
        // SAFETY: the caller's promise.
        Rc::clone(unsafe { &self.held.owner })
    }

    /// Whether a cancel can still change something. An operation with a result has done its work: what is awaited is the release of its
    /// memory. What has an owner can be multishot, and then goes on after any number of results: none is noted for it.
    fn can_be_cancelled(&self) -> bool {
        self.in_kernel() > 0 && !self.has_result
    }

    /// How many entries the kernel may still be busy with.
    fn in_kernel(&self) -> u8 {
        match self.state {
            State::Started | State::Waiting | State::Dropped | State::Aside => 1,
            State::Owned => self.entries,
            State::Free | State::Done | State::Inbox => 0,
        }
    }
}

impl Vacant<'_> {
    /// The token of what is put here.
    #[inline]
    pub(super) fn token(&self) -> Token {
        // SAFETY: `free` points to a slot, as it is not null.
        Token(unsafe { (*self.slots.free).id } & !UNUSED)
    }

    /// Put an operation in.
    #[inline]
    pub(super) fn operation(self, cancellable: bool) -> Token {
        self.fill(State::Started, Held { nothing: () }, cancellable)
    }

    /// Put entries in that `owner` hears of.
    #[inline]
    pub(super) fn owned(self, owner: Rc<dyn Completions>, entries: u8, ends: Ends) -> Token {
        let left = match ends {
            Ends::Each => entries,
            Ends::Once => 1,
        };
        // SAFETY: `free` points to a slot, as it is not null, and nothing else refers to it.
        unsafe { ((*self.slots.free).entries, (*self.slots.free).left) = (entries, left) };
        self.fill(State::Owned, Held { owner: ManuallyDrop::new(owner) }, true)
    }

    /// Put an inbox in.
    pub(super) fn inbox(self, owner: Rc<dyn Completions>) -> Token {
        self.fill(State::Inbox, Held { owner: ManuallyDrop::new(owner) }, false)
    }

    /// `held` is what `state` says.
    #[inline]
    fn fill(self, state: State, held: Held, cancellable: bool) -> Token {
        let token = self.token();
        // SAFETY: `free` points to a slot, as it is not null, and nothing else refers to it.
        let slot = unsafe { &mut *self.slots.free };
        // SAFETY: a slot in the list is free, and then `next` is there.
        self.slots.free = unsafe { slot.held.next };
        slot.id = token.0;
        slot.held = held;
        (slot.state, slot.has_result, slot.cancellable, slot.cancelled, slot.missed) = (state, false, cancellable, false, false);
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
        match slots.complete(user_data, res, flags) {
            Reaped::Work(work) => vec![work],
            Reaped::Nothing | Reaped::Empty => vec![],
            Reaped::Cancel(id, _) => panic!("{id} is to be cancelled"),
        }
    }

    fn run(work: Vec<Work>) {
        work.into_iter().for_each(|work| work.run(|waker, _| waker.wake()));
    }

    impl Slots {
        /// Make the next use of slot `index` its last one.
        fn wear_out(&mut self, index: u64) {
            // SAFETY: `at` points to a slot, and nothing else refers to it.
            unsafe { (*self.at(index)).id = (ID & (UNUSED - 1) & !self.mask) | index | UNUSED };
        }
    }

    /// End an operation, so that its slot is free.
    fn free(slots: &mut Slots, token: Token) {
        assert!(complete(slots, token.0, 0, 0).is_empty());
        assert!(matches!(slots.abandon(token), Found::Done(0, 0)));
    }

    #[test]
    fn a_result_is_handed_out_once_and_wakes_the_last_task_that_asked() -> Result<(), RingError> {
        let mut slots = Slots::new(8);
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
        let mut slots = Slots::new(8);
        let token = slots.vacant()?.operation(true);
        assert!(complete(&mut slots, token.0, 100, MORE).is_empty());
        assert!(matches!(slots.poll(token, Waker::noop()), Polled::NeedsWaker));
        assert!(complete(&mut slots, token.0, 0, 0).is_empty());
        assert!(matches!(slots.poll(token, Waker::noop()), Polled::Ready(100, 0)));
        Ok(())
    }

    #[test]
    fn dropped_data_lives_until_the_last_completion() -> Result<(), RingError> {
        let mut slots = Slots::new(8);
        let token = slots.vacant()?.operation(true);
        let (boxed, discarded, alive) = data();
        assert!(matches!(slots.abandon(token), Found::InFlight));
        assert!(matches!(slots.keep(token, boxed), Ok((LetGo::Nothing, true))));
        run(complete(&mut slots, token.0, 5, MORE));
        assert_eq!((discarded.get(), Rc::strong_count(&alive)), (None, 2));
        run(complete(&mut slots, token.0, 0, 0));
        assert_eq!((discarded.get(), Rc::strong_count(&alive)), (Some(5), 1));
        Ok(())
    }

    #[test]
    fn dropping_says_when_a_cancel_makes_sense() -> Result<(), RingError> {
        let mut slots = Slots::new(8);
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
    fn an_operation_that_nobody_waits_for_gives_its_slot_back_and_its_owner_hears_the_first_result() -> Result<(), RingError> {
        let mut slots = Slots::new(2);
        let (count, log) = (Arc::new(Count::default()), Rc::new(Log::default()));
        let first = slots.vacant()?.operation(true);
        assert!(matches!(slots.set_waker(first, Waker::from(count.clone())), Stored::First));
        assert!(matches!(slots.hand_over(first, log.clone()), HandedOver::InFlight(LetGo::Waker(_))));
        assert_eq!((slots.cancel_count(first), slots.in_flight().0, Arc::strong_count(&count)), (1, 1, 1));
        // As with a zero-copy send: the memory is still in use after the result.
        assert!(complete(&mut slots, first.0, 7, MORE).is_empty());
        assert_eq!(slots.free(2), 1);
        let work = complete(&mut slots, first.0, 0, 0);
        assert_eq!(slots.free(2), 2, "before anybody asks for the result");
        run(work);
        assert_eq!(*log.0.borrow(), [Completion { res: 7, flags: 0, entry: 0, last: true }]);
        assert!(matches!(slots.take_back(first), LetGo::Nothing), "it is over");

        // Taken back it is as before, also with a result that came meanwhile.
        let second = slots.vacant()?.operation(true);
        assert!(matches!(slots.hand_over(second, log.clone()), HandedOver::InFlight(LetGo::Nothing)));
        assert!(complete(&mut slots, second.0, 5, MORE).is_empty());
        assert!(matches!(slots.take_back(second), LetGo::Owner(_)));
        assert!(matches!(slots.take_back(second), LetGo::Nothing));
        assert!(complete(&mut slots, second.0, 0, 0).is_empty());
        assert!(matches!(slots.poll(second, Waker::noop()), Polled::Ready(5, 0)));

        let done = slots.vacant()?.operation(true);
        assert!(complete(&mut slots, done.0, 3, 0).is_empty());
        assert!(matches!(slots.hand_over(done, log.clone()), HandedOver::Done(3, 0)));
        assert_eq!((slots.free(2), log.0.borrow().len(), Rc::strong_count(&log)), (2, 1, 1));

        // The kernel may still use what the owner has when the ring closes: never freed.
        let lost = slots.vacant()?.operation(true);
        assert!(matches!(slots.hand_over(lost, log.clone()), HandedOver::InFlight(_)));
        // Its owner hears of the end, through a reference of its own.
        let work = slots.close();
        assert!(matches!(work[..], [Work::Close(_)]));
        assert_eq!(Rc::strong_count(&log), 3);
        drop(work);
        assert_eq!(Rc::strong_count(&log), 2);
        assert!(matches!(slots.hand_over(lost, log.clone()), HandedOver::Lost));
        assert!(matches!(slots.take_back(lost), LetGo::Nothing));
        // SAFETY: the count of the one that was leaked, which nobody uses.
        unsafe { Rc::decrement_strong_count(Rc::as_ptr(&log)) };
        Ok(())
    }

    #[test]
    fn a_cancel_that_missed_tells_whether_it_did_before() -> Result<(), RingError> {
        let mut slots = Slots::new(2);
        for _ in 0..2 {
            let token = slots.vacant()?.owned(Rc::new(Log::default()), 1, Ends::Each);
            for expected in [Missed::First, Missed::Again, Missed::Again] {
                let reaped = slots.complete(cancel_user_data(token), -libc::ENOENT, 0);
                assert!(matches!(reaped, Reaped::Cancel(id, missed) if (id, missed) == (token.0, expected)));
            }
            run(complete(&mut slots, token.0, 0, 0));
        }
        Ok(())
    }

    #[test]
    fn a_cancel_that_found_nothing_is_to_be_asked_again_while_its_target_runs() -> Result<(), RingError> {
        let mut slots = Slots::new(8);
        let again = |slots: &mut Slots, token: Token, res| match slots.complete(cancel_user_data(token), res, 0) {
            Reaped::Cancel(id, _) => id == token.0,
            Reaped::Nothing => false,
            Reaped::Work(_) | Reaped::Empty => panic!("something else"),
        };
        let chain = slots.vacant()?.owned(Rc::new(Log::default()), 2, Ends::Each);
        let running = slots.vacant()?.operation(true);
        for (answer, expected) in
            [(-libc::ENOENT, (true, true)), (0, (false, false)), (-libc::EALREADY, (true, false)), (-libc::EINVAL, (false, false))]
        {
            assert_eq!((again(&mut slots, chain, answer), again(&mut slots, running, answer)), expected, "{answer}");
        }
        // Of a chain the next entry can still begin. An operation with a result only holds its memory.
        run(complete(&mut slots, chain.0, 0, 0));
        assert!(complete(&mut slots, running.0, 1, MORE).is_empty());
        assert_eq!((again(&mut slots, chain, -libc::ENOENT), again(&mut slots, running, -libc::ENOENT)), (true, false));
        run(complete(&mut slots, entry_user_data(chain, 1), 0, 0));
        // A multishot entry goes on after its first result.
        let multishot = slots.vacant()?.owned(Rc::new(Log::default()), 1, Ends::Each);
        run(complete(&mut slots, multishot.0, 1, MORE));
        assert!(again(&mut slots, multishot, -libc::ENOENT));
        run(complete(&mut slots, multishot.0, 0, 0));
        assert!(!again(&mut slots, multishot, -libc::ENOENT));
        let inbox = slots.vacant()?.inbox(Rc::new(Log::default()));
        for ended in [chain, inbox] {
            assert!(!again(&mut slots, ended, -libc::ENOENT), "nothing is in flight");
        }
        assert!(complete(&mut slots, u64::MAX, -libc::ENOENT, 0).is_empty());
        assert!(complete(&mut slots, running.0, 0, 0).is_empty());
        Ok(())
    }

    #[test]
    fn a_stale_token_reaches_nothing() -> Result<(), RingError> {
        let mut slots = Slots::new(8);
        let old = slots.vacant()?.operation(true);
        assert!(complete(&mut slots, old.0, 1, 0).is_empty());
        assert!(matches!(slots.poll(old, Waker::noop()), Polled::Ready(1, 0)));
        let new = slots.vacant()?.operation(true);
        assert_eq!(new.0 & slots.mask, old.0 & slots.mask, "the slot is used again");
        assert!(complete(&mut slots, old.0, 2, 0).is_empty());
        assert_eq!((slots.cancel_count(old), slots.cancel_count(new)), (0, 1));
        assert!(complete(&mut slots, u64::MAX, 3, 0).is_empty());
        assert!(matches!(slots.poll(new, Waker::noop()), Polled::NeedsWaker));
        Ok(())
    }

    #[test]
    fn an_owner_hears_of_every_completion_and_of_the_last_one() -> Result<(), RingError> {
        let mut slots = Slots::new(8);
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
        let mut slots = Slots::new(8);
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
        let mut slots = Slots::new(8);
        let log = Rc::new(Log::default());
        let token = slots.vacant()?.inbox(log.clone());
        run(complete(&mut slots, token.0, 1, 0));
        run(complete(&mut slots, token.0, 2, 0));
        assert_eq!(slots.in_flight().0, 0, "the kernel owes it nothing");
        assert!(slots.is_inbox(token));
        drop(slots.close_inbox(token));
        assert!(!slots.is_inbox(token));
        run(complete(&mut slots, token.0, 3, 0));
        assert_eq!((log.0.borrow().len(), Rc::strong_count(&log)), (2, 1));
        Ok(())
    }

    #[test]
    fn a_late_message_to_a_closed_inbox_never_completes_an_operation() -> Result<(), RingError> {
        let mut slots = Slots::new(8);
        let inbox = slots.vacant()?.inbox(Rc::new(Log::default()));
        drop(slots.close_inbox(inbox));
        // Also where a generation of 24 or of 32 bits would be that of the inbox again.
        for generation in [1, 1 << 24, 1 << 32] {
            // SAFETY: `at` points to a slot, and nothing else refers to it.
            unsafe { (*slots.at(0)).id = (generation * 8) | UNUSED };
            let running = slots.vacant()?.operation(true);
            assert_eq!(running.0, generation * 8, "in the slot of the inbox");
            assert!(complete(&mut slots, inbox.0, 42, 0).is_empty());
            assert!(matches!(slots.poll(running, Waker::noop()), Polled::NeedsWaker));
            free(&mut slots, running);
        }
        Ok(())
    }

    #[test]
    fn a_slot_is_given_up_when_its_generations_are_used_up() -> Result<(), RingError> {
        let mut slots = Slots::new(2);
        slots.wear_out(0);
        let last = slots.vacant()?.operation(true);
        assert_eq!((last.0, slots.cancel_count(last)), (ID & (UNUSED - 1) & !1, 1));
        assert!(complete(&mut slots, entry_user_data(last, 126), 7, 0).is_empty());
        assert!(matches!(slots.poll(last, Waker::noop()), Polled::Ready(7, 0)));
        let next = slots.vacant()?.operation(true);
        assert_eq!(next, Token(1), "the other slot");
        assert_eq!(slots.vacant().err(), Some(RingError::TooManyInFlight), "one slot less");
        assert!(complete(&mut slots, last.0, 8, 0).is_empty());
        assert_eq!((slots.cancel_count(last), slots.cancel_count(next)), (0, 1));
        assert_eq!(slots.in_flight(), (1, vec![next]));
        // Whatever a message from another ring claims to be for, the slot given up hears nothing.
        for user_data in [last.0, 0, UNUSED, last.0 | UNUSED, u64::MAX, 1 << 63] {
            assert!(complete(&mut slots, user_data, 9, 0).is_empty());
        }
        assert_eq!(slots.all()[0].state, State::Free);
        Ok(())
    }

    #[test]
    fn there_are_as_many_slots_as_asked_for_and_no_more() -> Result<(), RingError> {
        for (count, expected) in [(1, 1), (2, 2), (3, 4), (8, 8)] {
            let mut slots = Slots::new(count);
            assert_eq!((slots.free(usize::MAX), slots.free(1), slots.free(0)), (expected, 1, 0));
            for round in 0..2 {
                let open = (0..expected).map(|_| Ok(slots.vacant()?.operation(true))).collect::<Result<Vec<_>, RingError>>()?;
                assert_eq!((slots.vacant().err(), slots.free(9)), (Some(RingError::TooManyInFlight), 0), "round {round}");
                // An id that differs only above the bits the table needs is of another generation, not of another slot.
                assert_eq!(slots.cancel_count(Token(open[0].0 + 2 * expected as u64)), 0);
                open.into_iter().for_each(|token| free(&mut slots, token));
            }
            assert_eq!(slots.free(usize::MAX), expected);
        }
        Ok(())
    }

    #[test]
    fn a_table_that_goes_drops_the_wakers_and_owners_nobody_took() -> Result<(), RingError> {
        let (log, task) = (Rc::new(Log::default()), Arc::new(Count::default()));
        let mut slots = Slots::new(4);
        let _inbox = slots.vacant()?.inbox(log.clone());
        let waiting = slots.vacant()?.operation(true);
        assert!(matches!(slots.set_waker(waiting, Waker::from(task.clone())), Stored::First));
        let _started = slots.vacant()?.operation(true);
        assert_eq!((Rc::strong_count(&log), Arc::strong_count(&task)), (2, 2));
        drop(slots);
        assert_eq!((Rc::strong_count(&log), Arc::strong_count(&task)), (1, 1));
        Ok(())
    }

    /// The end of the ring with something in flight: the task that waits is woken, and each owner told once. What is done, dropped or not
    /// polled yet has nobody to tell.
    #[test]
    fn closing_wakes_who_waits_and_tells_the_owners() -> Result<(), RingError> {
        #[derive(Default)]
        struct Told(Cell<usize>);
        impl Completions for Told {
            fn completed(&self, _: Completion) {}

            fn closed(&self) {
                self.0.set(self.0.get() + 1);
            }
        }
        let (told, task) = (Rc::new(Told::default()), Arc::new(Count::default()));
        let mut slots = Slots::new(8);
        let waiting = slots.vacant()?.operation(true);
        assert!(matches!(slots.set_waker(waiting, Waker::from(task.clone())), Stored::First));
        let _started = slots.vacant()?.operation(true);
        let done = slots.vacant()?.operation(true);
        assert!(complete(&mut slots, done.0, 1, 0).is_empty());
        let _owned = slots.vacant()?.owned(told.clone(), 2, Ends::Each);
        let _inbox = slots.vacant()?.inbox(told.clone());
        let aside = slots.vacant()?.operation(true);
        assert!(matches!(slots.hand_over(aside, told.clone()), HandedOver::InFlight(_)));
        let work = slots.close();
        assert_eq!((work.len(), task.0.load(Relaxed), told.0.get()), (4, 0, 0), "nothing runs while the table is borrowed");
        run(work);
        assert_eq!((task.0.load(Relaxed), told.0.get(), Arc::strong_count(&task)), (1, 3, 1));
        assert!(slots.close().is_empty(), "only once");
        // The entries and the operation that was set aside keep their owner for the kernel; the inbox let go of it.
        assert_eq!(Rc::strong_count(&told), 3);
        // SAFETY: the counts of the two that were leaked, which nobody uses.
        unsafe {
            Rc::decrement_strong_count(Rc::as_ptr(&told));
            Rc::decrement_strong_count(Rc::as_ptr(&told));
        }
        Ok(())
    }

    #[test]
    fn what_takes_the_place_of_a_waker_hands_it_out() -> Result<(), RingError> {
        let task = Arc::new(Count::default());
        let mut slots = Slots::new(1);
        let token = slots.vacant()?.operation(true);
        assert!(matches!(slots.set_waker(token, Waker::from(task.clone())), Stored::First));
        let (boxed, discarded, alive) = data();
        let Ok((was, true)) = slots.keep(token, boxed) else { panic!("not kept") };
        assert_eq!((matches!(was, LetGo::Waker(_)), Arc::strong_count(&task)), (true, 2));
        drop(was);
        assert_eq!(Arc::strong_count(&task), 1);
        run(complete(&mut slots, token.0, 3, 0));
        assert_eq!((discarded.get(), Rc::strong_count(&alive), slots.free(2)), (Some(3), 1, 1));
        Ok(())
    }

    #[test]
    fn free_slots_are_used_again_the_last_one_first() -> Result<(), RingError> {
        let mut slots = Slots::new(4);
        let [a, b, c] = [slots.vacant()?.operation(true), slots.vacant()?.operation(true), slots.vacant()?.operation(true)];
        assert_eq!([a, b, c], [Token(0), Token(1), Token(2)]);
        [b, a, c].into_iter().for_each(|token| free(&mut slots, token));
        // Room that is not used stays.
        let _ = slots.vacant()?;
        for expected in [c, a, b] {
            assert_eq!(slots.vacant()?.operation(true).0, expected.0 + 4, "the same slot under an id of its own");
        }
        assert_eq!(slots.vacant()?.token(), Token(3), "the one never used");
        Ok(())
    }

    #[test]
    fn a_slot_that_is_not_in_use_has_an_id_that_nothing_names() -> Result<(), RingError> {
        let mut slots = Slots::new(8);
        let (used, unused) = (slots.vacant()?.operation(true), slots.vacant()?.token());
        free(&mut slots, used);
        for token in [used, unused, Token(used.0 + 8), Token(used.0 + 1)] {
            assert!(complete(&mut slots, token.0, 1, 0).is_empty());
            assert!(matches!(slots.set_waker(token, Waker::noop().clone()), Stored::Refused(_)));
            assert!(matches!(slots.poll(token, Waker::noop()), Polled::Lost));
            assert!(matches!(slots.abandon(token), Found::Lost));
        }
        // What the last use left behind is not seen by the next.
        let next = slots.vacant()?.operation(false);
        assert_eq!((next.0, slots.in_flight()), (used.0 + 8, (1, vec![])));
        assert!(matches!(slots.poll(next, Waker::noop()), Polled::NeedsWaker));
        assert!(matches!(slots.keep(next, data().0), Ok((LetGo::Nothing, false))));
        run(complete(&mut slots, next.0, 0, 0));
        Ok(())
    }

    // Leaks on purpose, which miri reports.
    #[cfg_attr(miri, ignore)]
    #[test]
    fn closing_never_frees_what_the_kernel_may_use() -> Result<(), RingError> {
        let mut slots = Slots::new(8);
        let log = Rc::new(Log::default());
        let running = slots.vacant()?.operation(true);
        let (dropped, owned) = (slots.vacant()?.operation(true), slots.vacant()?.owned(log.clone(), 1, Ends::Each));
        let inbox = slots.vacant()?.inbox(log.clone());
        let (boxed, discarded, alive) = data();
        assert!(slots.keep(dropped, boxed).is_ok());
        assert_eq!(slots.in_flight(), (3, vec![running, dropped, owned]));
        let done = slots.vacant()?.operation(true);
        assert!(complete(&mut slots, done.0, 6, 0).is_empty());
        // The owner of the entries and that of the inbox are told, and the first is kept all the same.
        let work = slots.close();
        assert!(matches!(work[..], [Work::Close(_), Work::Close(_)]));
        drop(work);
        assert!(matches!(slots.close_inbox(inbox), LetGo::Nothing));
        assert!(matches!(slots.poll(done, Waker::noop()), Polled::Ready(6, 0)), "a result that came is still there");
        assert!(matches!(slots.poll(running, Waker::noop()), Polled::Lost));
        assert!(matches!(slots.abandon(running), Found::Lost));
        assert!(complete(&mut slots, running.0, 1, 0).is_empty());
        assert_eq!(slots.in_flight(), (0, vec![]));
        drop(slots);
        assert_eq!((discarded.get(), Rc::strong_count(&alive)), (None, 2), "leaked, not freed");
        assert_eq!(Rc::strong_count(&log), 2);
        Ok(())
    }
}
