//! The wheel. Adapted from `wheel/` of the time driver of `monoio-gatotkaca-zc`, and so from Tokio.
//!
//! Six wheels, each with 64 slots. A slot of the first is one tick, a slot of each other a whole turn of the one before: with ticks of a
//! millisecond, 1 ms, 64 ms, 4 s, 4 min, 4.7 h and 12 days. A timer is in the finest wheel in which it does not share the slot with the
//! present. When a slot of a coarse wheel comes, its timers move down; from the first wheel they are due. A timer that is further away than
//! the whole last wheel, about two years, goes round in it until it is not.
//!
//! Invariants:
//! - What is linked nowhere is [`Place::Fired`] or [`Place::Free`]. Everything else is in the list that its [`Place`] names, and only there.
//! - `Entry::linked` is not before the start of its slot and not after `Entry::when`. So a timer that is moved to a later time can stay
//!   where it is: when its slot comes, it goes on to where it belongs.
//! - No waker is cloned, woken or dropped here. All that is let go is handed out, for a caller who has to release a lock first.

use std::{fmt, mem, task::Waker};

/// The tick that never comes: as an answer, that nothing is going to happen. As the time of a timer, that it waits until it is taken back.
pub const NEVER: u64 = u64::MAX;

/// Six turns of 64 slots reach far enough, and the slots of one fit the bits of a word.
const LEVELS: usize = 6;
const SLOT_BITS: u32 = 6;
const SLOTS: usize = 1 << SLOT_BITS;
/// How many ticks the last wheel takes for a turn.
const TURN: u64 = 1 << (SLOT_BITS * LEVELS as u32);

/// No entry.
const NIL: u32 = u32::MAX;

/// Which timer: from [`Wheel::insert`] until [`Wheel::remove`], also after it was due. It cannot be copied, so that nobody uses the number of
/// one that was taken back.
#[derive(Debug, PartialEq, Eq)]
pub struct Key(u32);

impl Key {
    /// The number in it, to keep the key where its type is not known. [`from_bits`](Self::from_bits) makes the same key again.
    pub fn into_bits(self) -> u64 {
        self.0.into()
    }

    /// The key of this number. A number that belongs to no timer is a key for which every method does nothing, but one that was taken back can
    /// name a newer timer.
    pub fn from_bits(bits: u64) -> Self {
        // UNWRAP: does not panic. What is no number of an entry names none.
        Self(u32::try_from(bits).unwrap_or(NIL))
    }
}

/// How it stands with a timer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Check {
    /// Its time has come, and its waker was handed out. It is still to be removed.
    Fired,
    /// It will hand out the waker of the task that asks.
    Waits,
    /// It will hand out another: call [`Wheel::set_waker`] with a clone of the right one.
    NeedsWaker,
}

/// Where an entry is.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Place {
    /// In the list of those that can be used again.
    Free,
    Slot {
        level: u8,
        slot: u8,
    },
    /// Its time has come, and it waits to be handed out.
    Due,
    /// It was handed out.
    Fired,
}

impl Place {
    /// Whether the timer still waits: in a slot or due, and not handed out.
    fn waits(self) -> bool {
        matches!(self, Self::Slot { .. } | Self::Due)
    }
}

struct Entry {
    /// The tick it is due at.
    when: u64,
    /// The one it was linked by.
    linked: u64,
    /// `NIL` if it is not there. `next` also links the free entries.
    previous: u32,
    next: u32,
    place: Place,
    /// `Waker::noop` while there is none.
    waker: Waker,
}

/// The oldest first.
#[derive(Clone, Copy)]
struct List {
    first: u32,
    last: u32,
}

const EMPTY: List = List { first: NIL, last: NIL };

struct Level {
    /// The slots that are not empty, a bit for each.
    occupied: u64,
    slots: [List; SLOTS],
}

/// The next slot that is not empty.
#[derive(Clone, Copy)]
struct Expiration {
    level: usize,
    slot: usize,
    /// When it starts.
    start: u64,
}

/// See the [crate].
///
/// It grows with the number of timers and never gets smaller.
pub struct Wheel {
    /// The tick up to which everything was handed out or moved.
    now: u64,
    levels: Box<[Level; LEVELS]>,
    due: List,
    entries: Vec<Entry>,
    /// The first of the free entries.
    free: u32,
    /// How many wait or are due.
    len: usize,
}

impl Wheel {
    /// An empty wheel, at the tick `now`.
    pub fn new(now: u64) -> Self {
        let level = |_| Level { occupied: 0, slots: [EMPTY; SLOTS] };
        Self { now, levels: Box::new(std::array::from_fn(level)), due: EMPTY, entries: Vec::new(), free: NIL, len: 0 }
    }

    /// The tick it is at: that of the last [`advance`](Self::advance).
    pub fn now(&self) -> u64 {
        self.now
    }

    /// How many timers were not handed out yet.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether no timer is left to be handed out.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Register a timer: `waker` is handed out once the tick `when` has begun. One in the past is handed out next.
    pub fn insert(&mut self, when: u64, waker: Waker) -> Key {
        let entry = Entry { when, linked: when, previous: NIL, next: NIL, place: Place::Free, waker };
        let mut index = self.free;
        if index == NIL {
            // There is no memory for so many that the number would not fit.
            index = self.entries.len() as u32;
            self.entries.push(entry);
        } else {
            self.free = mem::replace(self.at(index), entry).next;
        }
        self.link(index, self.now);
        self.len += 1;
        Key(index)
    }

    /// How it stands with a timer, for the task of `waker`.
    pub fn check(&self, key: &Key, waker: &Waker) -> Check {
        match self.entries.get(key.0 as usize) {
            Some(entry) if entry.place.waits() => {
                if entry.waker.will_wake(waker) {
                    Check::Waits
                } else {
                    Check::NeedsWaker
                }
            }
            _ => Check::Fired,
        }
    }

    /// Hand out `waker` when the time has come, and not the one there was. Returns what is to be dropped: that one, or `waker` itself if the
    /// timer was handed out already.
    pub fn set_waker(&mut self, key: &Key, waker: Waker) -> Waker {
        match self.entries.get_mut(key.0 as usize) {
            Some(entry) if entry.place.waits() => mem::replace(&mut entry.waker, waker),
            _ => waker,
        }
    }

    /// Move a timer to the tick `when`. It keeps its waker. False, and nothing happens, if it was handed out already.
    ///
    /// To a later time this only notes it. [`next`](Self::next) can then tell the old one, once.
    pub fn reset(&mut self, key: &Key, when: u64) -> bool {
        let Some(entry) = self.entries.get_mut(key.0 as usize) else { return false };
        match entry.place {
            Place::Free | Place::Fired => return false,
            Place::Slot { .. } if when >= entry.linked => {
                entry.when = when;
                return true;
            }
            Place::Slot { .. } | Place::Due => {}
        }
        self.unlink(key.0);
        self.at(key.0).when = when;
        self.link(key.0, self.now);
        true
    }

    /// Take a timer back, or let go of one that was handed out. Returns its waker, to be dropped.
    pub fn remove(&mut self, key: Key) -> Waker {
        let index = key.0;
        let place = match self.entries.get(index as usize) {
            None | Some(Entry { place: Place::Free, .. }) => return Waker::noop().clone(),
            Some(entry) => entry.place,
        };
        if place != Place::Fired {
            self.unlink(index);
            self.len -= 1;
        }
        let free = mem::replace(&mut self.free, index);
        let entry = self.at(index);
        entry.place = Place::Free;
        entry.next = free;
        take(&mut entry.waker)
    }

    /// The tick up to which nothing happens: [`advance`](Self::advance) has nothing to do before. It can be earlier than the first timer, as
    /// that moves down the wheels on its way. [`NEVER`] if there is none, and the present if something is due.
    pub fn next(&self) -> u64 {
        if self.due.first != NIL {
            return self.now;
        }
        self.next_slot().map_or(NEVER, |slot| slot.start)
    }

    /// The time is `now`: hand out the waker of a timer that is due, those of an earlier tick first. Call it again until there is none, each
    /// time after the waker was woken, or dropped. A time before the last one counts as that.
    pub fn advance(&mut self, now: u64) -> Option<Waker> {
        loop {
            let index = self.due.first;
            if index != NIL {
                self.unlink(index);
                self.len -= 1;
                let entry = self.at(index);
                entry.place = Place::Fired;
                return Some(take(&mut entry.waker));
            }
            match self.next_slot() {
                Some(slot) if slot.start <= now => self.open(slot),
                _ => {
                    self.now = self.now.max(now);
                    return None;
                }
            }
        }
    }

    /// Take the wakers of all timers that wait, for one who stops driving the wheel. The timers stay, and hand out nothing any more.
    pub fn take_wakers(&mut self) -> Vec<Waker> {
        self.entries.iter_mut().filter(|entry| entry.place.waits()).map(|entry| take(&mut entry.waker)).collect()
    }

    fn at(&mut self, index: u32) -> &mut Entry {
        &mut self.entries[index as usize]
    }

    /// The time has come for a slot: its timers are due, or move down.
    fn open(&mut self, Expiration { level, slot, start }: Expiration) {
        // The whole list at once: what goes round the last wheel comes back to the same slot, and is not looked at again.
        let mut index = mem::replace(&mut self.levels[level].slots[slot], EMPTY).first;
        self.levels[level].occupied &= !(1 << slot);
        self.now = start;
        while index != NIL {
            let next = self.at(index).next;
            self.link(index, start);
            index = next;
        }
    }

    /// Put an entry where it belongs at the tick `now`, behind those that are there.
    fn link(&mut self, index: u32, now: u64) {
        let when = self.at(index).when;
        let place = if when <= now {
            Place::Due
        } else {
            let level = level_for(now, when);
            Place::Slot { level: level as u8, slot: (when >> (SLOT_BITS * level as u32)) as u8 % SLOTS as u8 }
        };
        let list = self.list(place);
        let last = mem::replace(&mut list.last, index);
        if last == NIL {
            list.first = index;
        } else {
            self.at(last).next = index;
        }
        let entry = self.at(index);
        (entry.linked, entry.previous, entry.next, entry.place) = (when, last, NIL, place);
        if let Place::Slot { level, slot } = place {
            self.levels[level as usize].occupied |= 1 << slot;
        }
    }

    /// Take an entry out of the list it is in. Its `place` is for the caller to set.
    fn unlink(&mut self, index: u32) {
        let &mut Entry { previous, next, place, .. } = self.at(index);
        if previous == NIL {
            self.list(place).first = next;
        } else {
            self.at(previous).next = next;
        }
        if next == NIL {
            self.list(place).last = previous;
        } else {
            self.at(next).previous = previous;
        }
        if let Place::Slot { level, slot } = place
            && previous == NIL
            && next == NIL
        {
            self.levels[level as usize].occupied &= !(1 << slot);
        }
    }

    /// The list of a place that has one.
    fn list(&mut self, place: Place) -> &mut List {
        match place {
            Place::Slot { level, slot } => &mut self.levels[level as usize].slots[slot as usize],
            Place::Due | Place::Free | Place::Fired => &mut self.due,
        }
    }

    /// The slot that comes first. Nothing in a coarser wheel comes before what is in a finer one.
    fn next_slot(&self) -> Option<Expiration> {
        self.levels.iter().enumerate().find(|(_, wheel)| wheel.occupied != 0).map(|(level, wheel)| {
            let shift = SLOT_BITS * level as u32;
            let present = self.now >> shift;
            // From the slot behind the present on, all round. The slot of the present is the last: what is in it belongs to the next turn, and
            // would hide the others (docs/GOTCHAS.md, "Found in the source").
            let ahead = u64::from(wheel.occupied.rotate_right((present + 1) as u32 % SLOTS as u32).trailing_zeros()) + 1;
            Expiration { level, slot: ((present + ahead) % SLOTS as u64) as usize, start: (present + ahead) << shift }
        })
    }
}

/// The wheel for a time that is later than `now`: the finest in which they have different slots.
fn level_for(now: u64, when: u64) -> usize {
    // What differs only in the first wheel is in it, and what the last does not reach goes round there.
    let differs = ((now ^ when) | (SLOTS as u64 - 1)).min(TURN - 1);
    (differs.ilog2() / SLOT_BITS) as usize
}

/// Take a waker out. None is left behind.
fn take(waker: &mut Waker) -> Waker {
    mem::replace(waker, Waker::noop().clone())
}

impl fmt::Debug for Wheel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Wheel").field("now", &self.now).field("len", &self.len).finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_level_is_the_finest_that_tells_them_apart() {
        for level in 1..LEVELS {
            let slot = 1 << (SLOT_BITS * level as u32);
            for (when, expected) in [(slot - 1, level - 1), (slot, level), (slot + 1, level), (slot * 63, level)] {
                assert_eq!(level_for(0, when), expected, "{when}");
            }
            // Next door, but over the edge of a slot.
            assert_eq!(level_for(slot - 1, slot), level);
        }
        for far in [TURN - 1, TURN, TURN * 5 + 3, NEVER] {
            assert_eq!(level_for(0, far), LEVELS - 1);
        }
    }
}
