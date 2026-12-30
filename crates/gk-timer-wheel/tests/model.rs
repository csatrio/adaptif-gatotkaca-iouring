//! What `tests/wheel.rs` does not do: a driver that stops in the middle of handing out, times moved into the past and to never,
//! numbers that name no timer any more, and whether the memory of the wheel stays as it is over many timers that come and go.

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    task::{Wake, Waker},
};

use gk_timer_wheel::{Check, Key, NEVER, Wheel};

thread_local! {
    /// The bytes this thread holds: what it took less what it gave back.
    static HELD: Cell<isize> = const { Cell::new(0) };
}

struct Counting;

// SAFETY: the allocator of the system does the work. The count is a cell of the thread without a destructor.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = HELD.try_with(|held| held.set(held.get() + layout.size() as isize));
        // SAFETY: the caller's layout, handed on.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let _ = HELD.try_with(|held| held.set(held.get() - layout.size() as isize));
        // SAFETY: the caller's pointer and layout, handed on.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn held() -> isize {
    HELD.with(Cell::get)
}

/// A task that writes down its number when it is woken.
struct Task(u64, Arc<AtomicU64>);

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        self.1.store(self.0, Relaxed);
    }
}

/// xorshift64*.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 16) % sides
    }

    /// A time from `now` on: near, far, at the edge of a slot of some wheel, a whole turn or more away, never, or in the past.
    fn time(&mut self, now: u64) -> u64 {
        match self.roll(10) {
            0 => now.saturating_sub(self.roll(200)),
            1 => NEVER,
            2 => NEVER - 1 - self.roll(3),
            3 | 4 => {
                // The edge of a slot, and one before and behind it.
                let slot = 1_u64 << (6 * (1 + self.roll(6)));
                ((now / slot + 1 + self.roll(3)) * slot + self.roll(3)).saturating_sub(1)
            }
            5 => now + (1 << 36) * self.roll(4) + self.roll(1 << 31),
            6 => now + self.roll(70),
            _ => {
                let bits = self.roll(40);
                now + self.roll(1 << bits)
            }
        }
    }
}

struct Timer {
    key: Key,
    when: u64,
    task: Arc<Task>,
    fired: bool,
}

struct Model {
    wheel: Wheel,
    woken: Arc<AtomicU64>,
    last: u64,
    /// By the number of the task that waits.
    timers: BTreeMap<u64, Timer>,
    /// The latest time the wheel was told.
    told: u64,
}

impl Model {
    fn new(now: u64) -> Self {
        Self { wheel: Wheel::new(now), woken: Arc::default(), last: 0, timers: BTreeMap::new(), told: now }
    }

    fn task(&mut self) -> Arc<Task> {
        self.last += 1;
        Arc::new(Task(self.last, self.woken.clone()))
    }

    /// The number of the task of `waker`; 0 for one of nobody.
    fn number(&self, waker: Waker) -> u64 {
        self.woken.store(0, Relaxed);
        waker.wake();
        self.woken.load(Relaxed)
    }

    fn insert(&mut self, when: u64) {
        let task = self.task();
        let key = self.wheel.insert(when, Waker::from(task.clone()));
        for other in self.timers.values() {
            assert_ne!(other.key, key, "two timers under one number");
        }
        self.timers.insert(task.0, Timer { key, when, task, fired: false });
    }

    /// The number of a timer at random that waits (`fired` false) or was handed out.
    fn pick(&self, dice: &mut Dice, fired: bool) -> u64 {
        let of_them: Vec<u64> = self.timers.iter().filter(|(_, timer)| timer.fired == fired).map(|(&number, _)| number).collect();
        if of_them.is_empty() { 0 } else { of_them[dice.roll(of_them.len() as u64) as usize] }
    }

    /// Hand out what is due at `now`, but not more than `most`. Returns whether the wheel said that there is no more.
    fn advance(&mut self, now: u64, most: u64) -> bool {
        self.told = self.told.max(now);
        for _ in 0..most {
            let Some(waker) = self.wheel.advance(self.told) else {
                for (number, timer) in &self.timers {
                    assert!(timer.fired || timer.when > self.told, "{number} for {} is late at {}", timer.when, self.told);
                }
                assert!(self.wheel.now() >= self.told);
                return true;
            };
            let number = self.number(waker);
            let Some(timer) = self.timers.get_mut(&number) else { panic!("{number} does not wait") };
            assert!(!timer.fired, "{number} twice");
            assert!(timer.when <= self.told, "{number} for {} is early at {}", timer.when, self.told);
            timer.fired = true;
        }
        false
    }

    fn check(&self) {
        let waiting = self.timers.values().filter(|timer| !timer.fired);
        assert_eq!(self.wheel.len(), waiting.clone().count());
        let next = self.wheel.next();
        match waiting.map(|timer| timer.when).min() {
            Some(when) => assert!(next <= when.max(self.wheel.now()), "{next}, {when}"),
            None => assert_eq!(next, NEVER),
        }
        assert!(next >= self.wheel.now());
    }

    fn remove(&mut self, number: u64) {
        let Some(timer) = self.timers.remove(&number) else { return };
        let bits = timer.key.into_bits();
        let waker = self.wheel.remove(Key::from_bits(bits));
        assert_eq!(self.number(waker), if timer.fired { 0 } else { number });
        assert_eq!(Arc::strong_count(&timer.task), 1, "the waker of {number} is kept somewhere");
        // The number names nobody now: nothing it is used for does anything.
        if self.timers.values().all(|other| other.key != Key::from_bits(bits)) {
            let stale = Key::from_bits(bits);
            let len = self.wheel.len();
            assert!(!self.wheel.reset(&stale, self.told + 3));
            assert_eq!(self.wheel.check(&stale, Waker::noop()), Check::Fired);
            let nobody = self.wheel.remove(stale);
            assert_eq!(self.number(nobody), 0);
            assert_eq!(self.wheel.len(), len);
        }
    }
}

fn seeds(usual: u64) -> u64 {
    // UNWRAP: does not panic. Without the variable, or with nonsense in it, it is the usual number.
    let asked = std::env::var("WHEEL_SEEDS").ok().and_then(|seeds| seeds.parse().ok()).unwrap_or(usual);
    if cfg!(miri) { 2 } else { asked }
}

#[test]
fn a_driver_that_stops_halfway_loses_and_repeats_nothing() {
    for seed in 1..=seeds(600) {
        let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let bits = dice.roll(41);
        let mut model = Model::new(dice.roll(1 << bits));
        for _ in 0..if cfg!(miri) { 150 } else { 800 } {
            match dice.roll(12) {
                0..4 => {
                    let when = dice.time(model.told);
                    model.insert(when);
                }
                4 => {
                    let number = model.pick(&mut dice, false);
                    model.remove(number);
                }
                5 => {
                    let number = model.pick(&mut dice, true);
                    model.remove(number);
                }
                // Moved: to later, to earlier, into the past, back and forth.
                6 | 7 => {
                    let number = model.pick(&mut dice, false);
                    for _ in 0..=dice.roll(3) {
                        let when = dice.time(model.told);
                        if let Some(timer) = model.timers.get_mut(&number) {
                            assert!(model.wheel.reset(&timer.key, when));
                            timer.when = when;
                        }
                    }
                    let number = model.pick(&mut dice, true);
                    if let Some(timer) = model.timers.get(&number) {
                        assert!(!model.wheel.reset(&timer.key, model.told + 9), "it was handed out");
                    }
                }
                // Another task waits for it.
                8 => {
                    let number = model.pick(&mut dice, false);
                    if let Some(mut timer) = model.timers.remove(&number) {
                        let task = model.task();
                        let old = model.wheel.set_waker(&timer.key, Waker::from(task.clone()));
                        assert_eq!(model.number(old), number);
                        assert_eq!(Arc::strong_count(&timer.task), 1);
                        timer.task = task;
                        model.timers.insert(timer.task.0, timer);
                    }
                }
                // Stops after some.
                9 => {
                    let to = dice.time(model.told).min(model.told + (1 << 38));
                    let most = dice.roll(4);
                    model.advance(to, most);
                }
                10 => {
                    let to = dice.time(model.told).min(model.told + (1 << 38));
                    assert!(model.advance(to, u64::MAX));
                }
                _ => {
                    let next = model.wheel.next();
                    if next != NEVER {
                        let most = dice.roll(3);
                        model.advance(next, if most == 0 { 1 } else { u64::MAX });
                    }
                }
            }
            model.check();
        }
        // Who stops driving gets each waker that waits, once.
        if seed % 3 == 0 {
            let mut numbers: Vec<u64> = model.wheel.take_wakers().into_iter().map(|waker| model.number(waker)).collect();
            numbers.sort_unstable();
            let waiting: Vec<u64> = model.timers.iter().filter(|(_, timer)| !timer.fired).map(|(&number, _)| number).collect();
            assert_eq!(numbers, waiting);
            for timer in model.timers.values_mut() {
                // The wheel has no waker of it any more, as of one that was handed out.
                timer.fired = true;
            }
            let numbers: Vec<u64> = model.timers.keys().copied().collect();
            for number in numbers {
                let Some(timer) = model.timers.remove(&number) else { continue };
                let nobody = model.wheel.remove(timer.key);
                assert_eq!(model.number(nobody), 0);
                assert_eq!(Arc::strong_count(&timer.task), 1);
            }
        } else {
            let numbers: Vec<u64> = model.timers.keys().copied().collect();
            for number in numbers {
                model.remove(number);
                model.check();
            }
        }
        assert!(model.wheel.is_empty() || seed % 3 == 0);
    }
}

/// One way of using timers, `rounds` times, on a wheel that goes on.
fn cycle(wheel: &mut Wheel, dice: &mut Dice, pattern: u64, rounds: u64) {
    let waker = Waker::noop();
    for _ in 0..rounds {
        let now = wheel.now();
        match pattern {
            // Taken back before it is due, from every wheel.
            0 => {
                let key = wheel.insert(dice.time(now), waker.clone());
                drop(wheel.remove(key));
            }
            // Due, handed out, then let go.
            1 => {
                let keys: Vec<Key> = (0..8).map(|ahead| wheel.insert(now + ahead * 61, waker.clone())).collect();
                while wheel.advance(now + 500).is_some() {}
                keys.into_iter().for_each(|key| drop(wheel.remove(key)));
            }
            // Moved back and forth, then taken back.
            2 => {
                let key = wheel.insert(now + 5, waker.clone());
                for _ in 0..6 {
                    let when = dice.time(now);
                    assert!(wheel.reset(&key, when));
                }
                drop(wheel.remove(key));
            }
            // Due and not handed out; and handed out, with a number that is used once too often.
            3 => {
                let due = wheel.insert(now, waker.clone());
                let fired = wheel.insert(now + 1, waker.clone());
                let far = wheel.insert(now + (1 << 37) + 5, waker.clone());
                let Some(first) = wheel.advance(now + 1) else { panic!("one is due") };
                drop(first);
                let bits = fired.into_bits();
                drop(wheel.remove(due));
                drop(wheel.remove(Key::from_bits(bits)));
                drop(wheel.remove(Key::from_bits(bits)));
                drop(wheel.remove(far));
                while wheel.advance(now + 1).is_some() {}
            }
            // The driver goes, and the timers after it.
            4 => {
                let keys: Vec<Key> = (0..8).map(|_| wheel.insert(dice.time(now), waker.clone())).collect();
                drop(wheel.take_wakers());
                keys.into_iter().for_each(|key| drop(wheel.remove(key)));
            }
            // Far ones that go round, driven as the wheel says.
            _ => {
                let keys = [NEVER, now + (1 << 36) * 3 + 77, now + 100].map(|when| wheel.insert(when, waker.clone()));
                for _ in 0..10 {
                    let next = wheel.next();
                    while wheel.advance(next).is_some() {}
                }
                keys.into_iter().for_each(|key| drop(wheel.remove(key)));
            }
        }
        assert!(wheel.is_empty());
    }
}

#[test]
fn the_wheel_is_as_large_after_many_timers_as_after_few() {
    let rounds = if cfg!(miri) { 50 } else { 200_000 };
    for pattern in 0..6 {
        let (mut wheel, mut dice) = (Wheel::new(12_345), Dice(0x1234_5678_9abc_def1 + pattern));
        cycle(&mut wheel, &mut dice, pattern, rounds);
        let few = held();
        cycle(&mut wheel, &mut dice, pattern, 2 * rounds);
        assert_eq!(held(), few, "pattern {pattern} grows");
        assert_eq!(wheel.next(), NEVER);
    }
}
