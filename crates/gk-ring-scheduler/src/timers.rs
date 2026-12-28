//! The timers of the ring, in a wheel.
//!
//! What is to happen next has to end the sleep of the ring. For that a timer of the kernel lies in a slot that is kept for it (`Alarm`): it is
//! set only when the ring is about to sleep, and only if it would come too late, so that many timers that come and go cost one entry now and
//! then. Without that slot, and when it is a matter of less than a tick, the sleep itself is limited.

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    task::{Poll, Waker},
    time::Duration,
};

use gk_ring_contracts::{
    completion::{Completion, Completions},
    errors::RingError,
    timer::{Deadline, Timer, Timers},
};
use gk_ring_core::{advanced::Alarm, ring::Handle};
use gk_timer_wheel::{Check, Key, NEVER, Ticks, Wheel};

/// What is done when the time of the next timer has come.
pub(crate) enum Bell {
    /// The kernel has a timer in the slot kept for it.
    Alarm(Alarm),
    /// Every sleep is limited.
    None,
}

/// What the kernel was told about the next timer.
#[derive(Clone, Copy)]
enum Told {
    /// Nothing that holds.
    Nothing,
    /// To go off at this tick, but that is still in the queue: it counts the time that is left from when the kernel takes it.
    Queued(u64),
    /// The kernel did not take it, so it goes off at a wrong time. Not told again while it can be there, or it would fill the queue.
    Refused,
    /// To go off at this tick, or not before it has to be told anew: `NEVER`.
    At(u64),
    /// It went off, and does so again after the same time.
    WentOff,
}

pub(crate) struct Wakeups {
    wheel: RefCell<Wheel>,
    ticks: Ticks,
    /// Nothing is due before this tick: looked at in every round, where the wheel would show. It can be too early, as taking a timer back
    /// leaves it, and is exact again after each look at the wheel.
    next: Cell<u64>,
    told: Cell<Told>,
    /// Nobody drives the ring any more.
    closed: Cell<bool>,
}

/// The kernel's timer went off, or ended.
impl Completions for Wakeups {
    fn completed(&self, completion: Completion) {
        self.told.set(if completion.more() { Told::WentOff } else { Told::Nothing });
    }
}

// Cloning, waking and dropping a waker is code of the executor: done while the wheel is not borrowed.
impl Wakeups {
    pub(crate) fn new(tick: Duration) -> Self {
        let ticks = Ticks::new(tick);
        let wheel = RefCell::new(Wheel::new(ticks.now()));
        Self { wheel, ticks, next: Cell::new(NEVER), told: Cell::new(Told::Nothing), closed: Cell::new(false) }
    }

    /// Take the slot of the ring, if `wanted`. There has to be another one: the ring is for something else.
    pub(crate) fn bell(self: &Rc<Self>, ring: &Handle, wanted: bool) -> Bell {
        if !wanted {
            return Bell::None;
        }
        match Alarm::new(ring, self.clone()) {
            Ok(alarm) => Bell::Alarm(alarm),
            // It works without.
            Err(_) => Bell::None,
        }
    }

    /// The ring is about to sleep, until so many `completions` are there: see to it that the next timer ends that. Returns how long the sleep
    /// may last at most.
    #[inline]
    pub(crate) fn before_sleep(&self, bell: &Bell, completions: u32) -> Duration {
        match (self.next.get(), self.told.get()) {
            // The timer of the kernel is one completion. If it went off before the sleep began, that would wait for the others.
            (next, _) if completions > 1 => self.ticks.until(next),
            (NEVER, Told::Nothing) => Duration::MAX,
            (next, Told::At(at)) if at <= next => Duration::MAX,
            (next, _) => self.tell(bell, next),
        }
    }

    #[cold]
    #[inline(never)]
    fn tell(&self, bell: &Bell, next: u64) -> Duration {
        let left = self.ticks.until(next);
        // Not for a moment only: it would go off again and again until it is told otherwise, which can take until the ring is next driven.
        if left >= self.ticks.length()
            && !matches!(self.told.get(), Told::Refused)
            && let Bell::Alarm(alarm) = bell
            && alarm.set(left).is_ok()
        {
            self.told.set(Told::Queued(next));
            return Duration::MAX;
        }
        left
    }

    /// The kernel was entered. Only if it took all that was queued does it know of the next timer.
    #[inline]
    pub(crate) fn entered(&self, ring: &Handle) {
        match self.told.get() {
            Told::Queued(at) => self.told.set(if ring.backlog().entries == 0 { Told::At(at) } else { Told::Refused }),
            // What it took now is of an earlier time.
            Told::Refused if ring.backlog().entries == 0 => self.told.set(Told::Nothing),
            // It refused, or stopped at an entry that is wrong. Then it did not get to tell what is over either, such as this timer.
            Told::At(_) if ring.backlog().entries > 0 => self.told.set(Told::Nothing),
            _ => {}
        }
    }

    /// The end of a round: wake the tasks whose time has come.
    #[inline]
    pub(crate) fn after_round(&self) {
        let next = self.next.get();
        if next == NEVER || matches!(self.told.get(), Told::At(at) if at <= next) {
            return;
        }
        let now = self.ticks.now();
        if now >= next {
            self.wake(now);
        }
    }

    /// Wake those that are due at the tick `now`. One at a time, so that a panic leaves the others: `next` is not touched before all are woken,
    /// and the next call goes on.
    #[cold]
    #[inline(never)]
    fn wake(&self, now: u64) {
        loop {
            let mut wheel = self.wheel.borrow_mut();
            let Some(waker) = wheel.advance(now) else {
                self.next.set(wheel.next());
                return;
            };
            drop(wheel);
            waker.wake();
        }
    }

    /// Nobody drives the ring any more. Returns the tasks that wait: once woken, they find that out.
    pub(crate) fn close(&self) -> Vec<Waker> {
        self.closed.set(true);
        self.next.set(NEVER);
        self.wheel.borrow_mut().take_wakers()
    }

    /// What a timer of a closed ring tells.
    fn at_the_end(end: Deadline) -> Result<(), RingError> {
        if end.is_over() { Ok(()) } else { Err(RingError::Closed) }
    }

    fn tick(&self, end: Deadline) -> u64 {
        match end {
            Deadline::At(time) => self.ticks.at_or_after(time),
            Deadline::Never => NEVER,
        }
    }

    /// Something is to happen at `tick`.
    fn sooner(&self, tick: u64) {
        self.next.set(self.next.get().min(tick));
    }

    /// Register a timer for the task of `waker`.
    fn register(&self, end: Deadline, waker: &Waker) -> Result<Timer, RingError> {
        let (when, waker) = (self.tick(end), waker.clone());
        let mut wheel = self.wheel.borrow_mut();
        if when <= wheel.now() {
            drop(wheel);
            // Here, and not while the wheel is borrowed.
            drop(waker);
            return Ok(Timer::Over);
        }
        if self.closed.get() {
            drop(wheel);
            drop(waker);
            return Self::at_the_end(end).map(|()| Timer::Over);
        }
        let key = wheel.insert(when, waker);
        self.sooner(when);
        Ok(Timer::Number(key.into_bits()))
    }

    /// Whether a registered timer is over. It is taken out then.
    fn is_over(&self, number: u64, waker: &Waker) -> bool {
        let key = Key::from_bits(number);
        let check = self.wheel.borrow().check(&key, waker);
        match check {
            Check::Waits => return false,
            Check::NeedsWaker => {
                let new = waker.clone();
                let old = self.wheel.borrow_mut().set_waker(&key, new);
                drop(old);
                // That code can have driven the ring.
                if self.wheel.borrow().check(&key, waker) != Check::Fired {
                    return false;
                }
            }
            Check::Fired => {}
        }
        self.forget(key);
        true
    }

    fn forget(&self, key: Key) {
        let waker = self.wheel.borrow_mut().remove(key);
        drop(waker);
    }
}

impl Timers for Wakeups {
    fn poll_timer(&self, timer: &mut Timer, end: Deadline, waker: &Waker) -> Poll<Result<(), RingError>> {
        match *timer {
            Timer::New => match self.register(end, waker) {
                Ok(registered) => *timer = registered,
                Err(error) => return Poll::Ready(Err(error)),
            },
            Timer::Number(number) if self.is_over(number, waker) => *timer = Timer::Over,
            // Taken out, so that the wheel keeps no task: a task holds its timers, and they hold the wheel.
            Timer::Number(number) if self.closed.get() => {
                *timer = Timer::New;
                self.forget(Key::from_bits(number));
                return Poll::Ready(Self::at_the_end(end));
            }
            Timer::Number(_) | Timer::Over => {}
        }
        if *timer == Timer::Over { Poll::Ready(Ok(())) } else { Poll::Pending }
    }

    fn move_timer(&self, timer: &mut Timer, end: Deadline) {
        if let Timer::Number(number) = *timer {
            let (when, key) = (self.tick(end), Key::from_bits(number));
            let moved = self.wheel.borrow_mut().reset(&key, when);
            if moved {
                self.sooner(when);
                return;
            }
            self.forget(key);
        }
        *timer = Timer::New;
    }

    fn drop_timer(&self, timer: Timer) {
        if let Timer::Number(number) = timer {
            self.forget(Key::from_bits(number));
        }
    }
}
