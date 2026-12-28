//! The timers that a thread of their own keeps.

use std::{
    fmt, io,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Mutex, MutexGuard, PoisonError},
    task::{Poll, Waker},
    thread,
    time::Duration,
};

use gk_ring_contracts::{
    builder::GkRingBuilder,
    errors::RingError,
    timer::{Deadline, Timer, Timers},
};
use gk_ring_utils::{GkRingArc, gk_ring_arc, gk_ring_arc_struct};
use gk_timer_wheel::{Check, Key, NEVER, Ticks, Wheel};

use crate::poller::Poller;

/// Timers for tasks on every thread, for a deadline that holds for several rings. It has a thread that does nothing else.
///
/// It is made once and handed to every thread that needs it: a clone is another handle of the same timers. There is none that everybody finds by
/// itself. The thread ends when the last handle is gone; each future that waits has one.
///
/// A task is woken from the thread of the timers. So its waker has to work from there, and to wake a ring that sleeps: with a message
/// to it (`InboxAddress` of `gk-ring-core`), say.
#[derive(Clone)]
pub struct GlobalTimer(GkRingArc<Owner>);

gk_ring_arc_struct! {
    /// What the handles share: gone with the last of them.
    struct Owner {
        shared: GkRingArc<Shared>,
    }
}

gk_ring_arc_struct! {
    /// What they share with the thread.
    struct Shared {
        state: Mutex<State>,
        poller: Poller,
        ticks: Ticks,
    }
}

struct State {
    wheel: Wheel,
    /// The thread looks at the wheel by itself at this tick, or before. 0 while it is awake: it looks before it sleeps.
    looks_at: u64,
    /// The last handle is gone.
    ended: bool,
}

// Cloning, waking and dropping a waker is code of an executor, which can use these timers: done while the state is not locked.
impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        // UNWRAP: does not panic. If a thread did with the lock, the state is as good as before.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The timers changed so that something happens at `when`. Lets go of the lock.
    fn sooner(&self, mut state: MutexGuard<'_, State>, when: u64) {
        let wake = when < state.looks_at;
        if wake {
            // Who comes with a later one until the thread is awake needs not wake it again.
            state.looks_at = when;
        }
        drop(state);
        if wake {
            self.poller.notify();
        }
    }

    fn tick(&self, end: Deadline) -> u64 {
        match end {
            Deadline::At(time) => self.ticks.at_or_after(time),
            Deadline::Never => NEVER,
        }
    }

    fn register(&self, end: Deadline, waker: &Waker) -> Timer {
        let when = self.tick(end);
        if when <= self.ticks.now() {
            return Timer::Over;
        }
        let waker = waker.clone();
        let mut state = self.lock();
        let key = state.wheel.insert(when, waker);
        self.sooner(state, when);
        Timer::Number(key.into_bits())
    }

    /// Whether a registered timer is over. It is taken out then.
    fn is_over(&self, number: u64, waker: &Waker) -> bool {
        let key = Key::from_bits(number);
        let check = self.lock().wheel.check(&key, waker);
        match check {
            Check::Waits => return false,
            Check::NeedsWaker => {
                let new = waker.clone();
                let mut state = self.lock();
                let old = state.wheel.set_waker(&key, new);
                // The time can have come since.
                let over = state.wheel.check(&key, waker) == Check::Fired;
                drop(state);
                drop(old);
                if !over {
                    return false;
                }
            }
            Check::Fired => {}
        }
        self.forget(key);
        true
    }

    fn forget(&self, key: Key) {
        let waker = self.lock().wheel.remove(key);
        drop(waker);
    }

    /// What the thread does, until the last handle is gone.
    fn run(&self) {
        let mut due = Vec::new();
        loop {
            let mut state = self.lock();
            if state.ended {
                return;
            }
            let now = self.ticks.now();
            while let Some(waker) = state.wheel.advance(now) {
                due.push(waker);
            }
            let next = state.wheel.next();
            state.looks_at = if due.is_empty() { next } else { 0 };
            drop(state);
            if due.is_empty() {
                // An error is not to be expected: the same call worked when the poller was made. Then it looks again.
                let _ = self.poller.wait(first_step(self.ticks.until(next)));
            }
            for waker in due.drain(..) {
                // Each is of another task, and the thread is for all: a panic in one must not end it. The hook has reported it.
                let _ = catch_unwind(AssertUnwindSafe(|| waker.wake()));
            }
        }
    }
}

/// How long to sleep at once, to be on time after `left`. The kernel allows itself to end a wait of `epoll` later by a thousandth of it, or by
/// 50 µs if that is more. So a long one ends early, by more than that, and the rest is another.
fn first_step(left: Duration) -> Duration {
    /// A thousandth of it is what a short wait is late by.
    const SHORT: Duration = Duration::from_millis(50);
    if left <= SHORT || left == Duration::MAX { left } else { left - left / 256 }
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.shared.lock().ended = true;
        self.shared.poller.notify();
    }
}

impl GlobalTimer {
    /// Start the thread, with the default settings.
    pub fn new() -> io::Result<Self> {
        Self::build(&GkRingBuilder::new())
    }

    /// Start the thread. Of the settings it takes [`timer_tick`](GkRingBuilder#structfield.timer_tick).
    pub fn build(settings: &GkRingBuilder) -> io::Result<Self> {
        let ticks = Ticks::new(settings.timer_tick);
        let state = Mutex::new(State { wheel: Wheel::new(ticks.now()), looks_at: 0, ended: false });
        let shared = gk_ring_arc!(Shared { state, poller: Poller::new()?, ticks });
        let thread = shared.clone();
        thread::Builder::new().name("gk-timer".into()).spawn(move || thread.run())?;
        Ok(Self(gk_ring_arc!(Owner { shared })))
    }
}

impl Timers for GlobalTimer {
    fn poll_timer(&self, timer: &mut Timer, end: Deadline, waker: &Waker) -> Poll<Result<(), RingError>> {
        let shared = &self.0.shared;
        match *timer {
            Timer::New => *timer = shared.register(end, waker),
            Timer::Number(number) if shared.is_over(number, waker) => *timer = Timer::Over,
            Timer::Number(_) | Timer::Over => {}
        }
        if *timer == Timer::Over { Poll::Ready(Ok(())) } else { Poll::Pending }
    }

    fn move_timer(&self, timer: &mut Timer, end: Deadline) {
        let shared = &self.0.shared;
        if let Timer::Number(number) = *timer {
            let (when, key) = (shared.tick(end), Key::from_bits(number));
            let mut state = shared.lock();
            if state.wheel.reset(&key, when) {
                return shared.sooner(state, when);
            }
            drop(state);
            shared.forget(key);
        }
        *timer = Timer::New;
    }

    fn drop_timer(&self, timer: Timer) {
        if let Timer::Number(number) = timer {
            self.0.shared.forget(Key::from_bits(number));
        }
    }
}

impl fmt::Debug for GlobalTimer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GlobalTimer").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_wait_ends_early_by_more_than_the_kernel_is_late() {
        for millis in [51, 1000, 3_600_000] {
            let left = Duration::from_millis(millis);
            let step = first_step(left);
            assert!(step + step / 1000 < left && step > left / 2, "{step:?} of {left:?}");
        }
        for whole in [Duration::ZERO, Duration::from_millis(50), Duration::MAX] {
            assert_eq!(first_step(whole), whole);
        }
    }
}
