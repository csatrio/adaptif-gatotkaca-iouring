//! The wheel against the simplest thing that does the same: a sorted map.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    task::{Wake, Waker},
};

use gk_timer_wheel::{Check, Key, NEVER, Wheel};

/// A task that writes down its number when it is woken.
struct Task(u64, Arc<AtomicU64>);

impl Wake for Task {
    fn wake(self: Arc<Self>) {
        self.1.store(self.0, Relaxed);
    }
}

/// Makes tasks, and tells which one a waker is for.
#[derive(Default)]
struct Tasks {
    woken: Arc<AtomicU64>,
    last: u64,
}

impl Tasks {
    fn waker(&mut self) -> (u64, Waker) {
        self.last += 1;
        (self.last, Waker::from(Arc::new(Task(self.last, self.woken.clone()))))
    }

    /// The number of the task of `waker`; 0 for one of nobody.
    fn number(&self, waker: Waker) -> u64 {
        self.woken.store(0, Relaxed);
        waker.wake();
        self.woken.load(Relaxed)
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

    /// Near and far alike: each length of a number is as likely.
    fn time(&mut self) -> u64 {
        let bits = self.roll(42);
        self.roll(1 << bits)
    }
}

struct Timer {
    key: Key,
    waker: Waker,
}

/// What the wheel has to know, sorted by time and number.
struct Model {
    wheel: Wheel,
    tasks: Tasks,
    waiting: BTreeMap<(u64, u64), Timer>,
    fired: Vec<Key>,
    now: u64,
}

impl Model {
    fn new(now: u64) -> Self {
        Self { wheel: Wheel::new(now), tasks: Tasks::default(), waiting: BTreeMap::new(), fired: Vec::new(), now }
    }

    fn insert(&mut self, when: u64) {
        let (number, waker) = self.tasks.waker();
        let key = self.wheel.insert(when, waker.clone());
        // Miri gives a clone another table of functions now and then, and so it counts as that of another task.
        assert!(self.wheel.check(&key, &waker) == Check::Waits || cfg!(miri));
        self.waiting.insert((when, number), Timer { key, waker });
    }

    /// Take out a timer at random.
    fn pick(&mut self, dice: &mut Dice) -> Option<((u64, u64), Timer)> {
        let index = dice.roll(self.waiting.len().max(1) as u64) as usize;
        let at = *self.waiting.keys().nth(index)?;
        self.waiting.remove(&at).map(|timer| (at, timer))
    }

    /// Hand out all that is due at `now`, and compare.
    fn advance(&mut self, now: u64) {
        self.now = self.now.max(now);
        let mut last = 0;
        while let Some(waker) = self.wheel.advance(now) {
            let number = self.tasks.number(waker);
            let Some(&at) = self.waiting.keys().find(|at| at.1 == number) else { panic!("{number} does not wait") };
            assert!(at.0 <= self.now, "{} at {} is early", at.0, self.now);
            // Those of the past, whatever their tick, come in the order they were registered.
            assert!(at.0 >= last || at.0 <= self.wheel.now(), "out of order");
            last = last.max(at.0);
            let Some(timer) = self.waiting.remove(&at) else { panic!("it was just there") };
            assert_eq!(self.wheel.check(&timer.key, &timer.waker), Check::Fired);
            assert!(!self.wheel.reset(&timer.key, self.now + 5), "too late to move it");
            self.fired.push(timer.key);
        }
        if let Some((&(when, _), _)) = self.waiting.first_key_value() {
            assert!(when > self.now, "{when} at {} is late", self.now);
        }
    }

    fn check(&self) {
        assert_eq!((self.wheel.len(), self.wheel.is_empty()), (self.waiting.len(), self.waiting.is_empty()));
        let next = self.wheel.next();
        match self.waiting.first_key_value() {
            Some((&(when, _), _)) => assert!(next <= when.max(self.now) && (next > self.now || when <= self.now), "{next}, {when}"),
            None => assert_eq!(next, NEVER),
        }
    }
}

/// How many rounds a test does. Miri is slower, and looks for other things.
fn seeds(usual: u64) -> u64 {
    // UNWRAP: does not panic. Without the variable, or with nonsense in it, it is the usual number.
    let asked = std::env::var("WHEEL_SEEDS").ok().and_then(|seeds| seeds.parse().ok()).unwrap_or(usual);
    if cfg!(miri) { 2 } else { asked }
}

#[test]
fn it_does_what_a_sorted_map_does() {
    for seed in 1..=seeds(400) {
        let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let start = dice.time();
        let mut model = Model::new(start);
        for _ in 0..if cfg!(miri) { 150 } else { 600 } {
            match dice.roll(8) {
                0..3 => {
                    let ahead = dice.time();
                    let when = if dice.roll(20) == 0 { model.now.saturating_sub(ahead) } else { model.now + ahead };
                    model.insert(when);
                }
                3 => {
                    if let Some(((_, number), timer)) = model.pick(&mut dice) {
                        let waker = model.wheel.remove(timer.key);
                        assert_eq!(model.tasks.number(waker), number);
                    }
                }
                // Moved, to later or earlier.
                4 => {
                    if let Some(((_, number), timer)) = model.pick(&mut dice) {
                        let when = model.now + dice.time();
                        assert!(model.wheel.reset(&timer.key, when));
                        model.waiting.insert((when, number), timer);
                    }
                }
                // Another task waits for it.
                5 => {
                    if let Some(((when, before), Timer { key, .. })) = model.pick(&mut dice) {
                        let (number, new) = model.tasks.waker();
                        assert_eq!(model.wheel.check(&key, &new), Check::NeedsWaker);
                        let old = model.wheel.set_waker(&key, new.clone());
                        assert_eq!(model.tasks.number(old), before);
                        model.waiting.insert((when, number), Timer { key, waker: new });
                    }
                }
                6 => {
                    let to = model.now + dice.time();
                    model.advance(to);
                }
                // As one who drives it: exactly when it says that something happens.
                _ => {
                    let next = model.wheel.next();
                    if next != NEVER {
                        model.advance(next);
                    }
                }
            }
            model.check();
            if dice.roll(4) == 0
                && let Some(key) = model.fired.pop()
            {
                let waker = model.wheel.remove(key);
                assert_eq!(model.tasks.number(waker), 0, "its waker is gone");
            }
        }
        // To the end, however far: the wheel tells the way.
        let (mut hops, timers) = (0, model.waiting.len());
        while model.wheel.next() != NEVER {
            model.advance(model.wheel.next());
            model.check();
            hops += 1;
        }
        // Each of the six wheels once, and round the last for those that are further than its turn (2^36 ticks of up to 2^42).
        assert!(model.waiting.is_empty() && hops <= timers * (6 + 64), "{hops} for {timers}");
    }
}

#[test]
fn a_timer_is_never_early_and_the_way_to_it_is_short() {
    for start in [0, 1, 63, 64, 4095, 1 << 30, (1 << 36) - 1, 1 << 36, (1 << 40) + 12_345] {
        for ahead in [1, 63, 64, 65, 4096, 1_000_000, (1 << 36) - 1, 1 << 36, (1 << 36) + 1] {
            let mut wheel = Wheel::new(start);
            let key = wheel.insert(start + ahead, Waker::noop().clone());
            let mut hops = 0;
            loop {
                let next = wheel.next();
                assert!(next <= start + ahead, "{start} + {ahead}: {next}");
                hops += 1;
                if wheel.advance(next).is_some() {
                    assert_eq!(next, start + ahead);
                    break;
                }
            }
            assert!(hops <= 7, "{start} + {ahead}: {hops}");
            wheel.remove(key);
            assert_eq!((wheel.next(), wheel.len()), (NEVER, 0));
        }
    }
}

#[test]
fn a_timer_a_whole_turn_away_does_not_hide_the_nearer_ones() {
    /// A slot of the last wheel.
    const SLOT: u64 = 1 << 30;
    for start in [0, 5, 63, 64, 70] {
        for (far, near) in [(64, 1), (64, 40), (63, 62), (128, 3), (65, 64)] {
            let mut wheel = Wheel::new(start * SLOT + 17);
            let _far = wheel.insert(wheel.now() + far * SLOT, Waker::noop().clone());
            let due = wheel.now() + near * SLOT;
            let _near = wheel.insert(due, Waker::noop().clone());
            while wheel.advance(wheel.next()).is_none() {}
            assert_eq!(wheel.now(), due, "{near} behind {far}, from {start}");
        }
    }
}

#[test]
fn one_moved_to_later_stays_where_it_is_until_its_old_time() {
    let mut wheel = Wheel::new(0);
    let key = wheel.insert(10, Waker::noop().clone());
    assert!(wheel.reset(&key, 50));
    assert_eq!(wheel.next(), 10, "it is only noted");
    assert!(wheel.advance(10).is_none());
    assert_eq!(wheel.next(), 50);
    // To earlier it moves at once, also into the past.
    assert!(wheel.reset(&key, 20));
    assert_eq!(wheel.next(), 20);
    assert!(wheel.reset(&key, 3));
    assert_eq!(wheel.next(), 10);
    // One that is due, but was not handed out, can still be moved.
    assert!(wheel.reset(&key, 30));
    assert!(wheel.advance(29).is_none());
    assert!(wheel.advance(30).is_some());
}

#[test]
fn a_time_that_goes_back_changes_nothing() {
    let mut wheel = Wheel::new(100);
    let _key = wheel.insert(105, Waker::noop().clone());
    assert!(wheel.advance(3).is_none());
    assert_eq!((wheel.now(), wheel.next()), (100, 105));
    assert!(wheel.advance(105).is_some());
}

#[test]
fn a_timer_for_never_waits_until_it_is_taken_back() {
    let mut wheel = Wheel::new(7);
    let key = wheel.insert(NEVER, Waker::noop().clone());
    // It goes round, and is never due.
    for _ in 0..200 {
        assert!(wheel.advance(wheel.next()).is_none());
    }
    assert!(wheel.now() > 1 << 36);
    wheel.remove(key);
    assert_eq!(wheel.next(), NEVER);
}

#[test]
fn one_who_stops_gets_all_the_wakers() {
    let (mut wheel, mut tasks) = (Wheel::new(0), Tasks::default());
    let mut keys: Vec<_> = [1, 5000, 3].map(|when| wheel.insert(when, tasks.waker().1)).into();
    assert!(wheel.advance(1).is_some());
    // Due, and not handed out.
    keys.push(wheel.insert(0, tasks.waker().1));
    let numbers: Vec<_> = wheel.take_wakers().into_iter().map(|waker| tasks.number(waker)).collect();
    assert_eq!(numbers, [2, 3, 4]);
    assert_eq!(wheel.advance(NEVER - 1).map(|waker| tasks.number(waker)), Some(0), "the timers stay, for nobody");
    for key in keys {
        assert_eq!(tasks.number(wheel.remove(key)), 0);
    }
    assert!(wheel.is_empty());
}

#[test]
fn the_number_of_no_timer_does_nothing() {
    let (mut wheel, mut tasks) = (Wheel::new(0), Tasks::default());
    let key = wheel.insert(9, tasks.waker().1);
    let bits = key.into_bits();
    for wrong in [bits + 1, u64::from(u32::MAX), u64::MAX] {
        let key = Key::from_bits(wrong);
        assert_eq!(wheel.check(&key, Waker::noop()), Check::Fired);
        assert!(!wheel.reset(&key, 3));
        let (number, waker) = tasks.waker();
        assert_eq!(tasks.number(wheel.set_waker(&key, waker)), number, "it comes back");
        assert_eq!(tasks.number(wheel.remove(key)), 0);
    }
    assert_eq!((wheel.len(), wheel.next()), (1, 9));
    assert_eq!(tasks.number(wheel.remove(Key::from_bits(bits))), 1);
    // Twice is once too often, and does nothing either.
    wheel.remove(Key::from_bits(bits));
    assert_eq!(wheel.len(), 0);
    let [first, second] = [1, 2].map(|when| wheel.insert(when, Waker::noop().clone()));
    assert_ne!(first, second, "one place is not given out twice");
}
