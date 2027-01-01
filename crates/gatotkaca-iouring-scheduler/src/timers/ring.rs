//! The timers of the ring, in a wheel of the crate `adaptif-gatotkaca-timers`: one of a single thread, which takes no lock.
//!
//! What is to happen next has to end the sleep of the ring. For that a timer of the kernel lies in a slot that is kept for it (`Alarm`): it is
//! set only when the ring is about to sleep, and only if it would come too late, so that many timers that come and go cost one entry now and
//! then. Without that slot, and when it is a matter of less than a tick, the sleep itself is limited.

use std::{
    cell::Cell,
    panic::resume_unwind,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    task::{Wake, Waker},
    time::{Duration, Instant},
};

use adaptif_gatotkaca_timers::{
    TimerLocalHandle, TimerLocalWheel,
    contracts::{Deadline, TimerDrive, TimerPanics},
};
use gatotkaca_iouring_contracts::completion::{Completion, Completions};
use gatotkaca_iouring_core::{advanced::Alarm, ring::Handle};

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
    /// To go off at this time, but that is still in the queue: it counts the time that is left from when the kernel takes it.
    Queued(Deadline),
    /// The kernel did not take it, so it goes off at a wrong time. Not told again while it can be there, or it would fill the queue.
    Refused,
    /// To go off at this time, or not before it has to be told anew: `Never`.
    At(Deadline),
    /// It went off, and does so again after the same time.
    WentOff,
}

/// The waker of who drives the wheel: it notes that a timer was set that is due before all that the wheel told of.
#[derive(Default)]
struct Sooner(AtomicBool);

// The wheel is of one thread, so the flag is only ever seen there. A waker has to be `Send`, hence the atomic.
impl Wake for Sooner {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Relaxed);
    }
}

pub(crate) struct Wakeups {
    wheel: TimerLocalWheel,
    /// What the ring hands to who waits.
    handle: TimerLocalHandle,
    /// How long a tick of the wheel is.
    tick: Duration,
    /// Nothing is due before this: looked at in every round, where asking the wheel would show. It can be too early, as taking a timer back
    /// leaves it, and is exact again after each look at the wheel.
    next: Cell<Deadline>,
    sooner: Arc<Sooner>,
    told: Cell<Told>,
}

/// The kernel's timer went off, or ended.
impl Completions for Wakeups {
    fn completed(&self, completion: Completion) {
        self.told.set(if completion.more() { Told::WentOff } else { Told::Nothing });
    }
}

/// Go on with the panic of a waker: with what the first one panicked with, as it was, if there were several. The hook has told of each.
fn go_on(panics: TimerPanics) {
    if let Some(first) = panics.into_payloads().into_iter().next() {
        resume_unwind(first);
    }
}

/// How long until `end`.
fn until(end: Deadline) -> Duration {
    match end {
        Deadline::At(time) => time.saturating_duration_since(Instant::now()),
        Deadline::Never => Duration::MAX,
    }
}

impl Wakeups {
    pub(crate) fn new(tick: Duration) -> Self {
        let wheel = TimerLocalWheel::with_tick(Instant::now(), tick);
        let sooner = Arc::new(Sooner::default());
        // The wheel keeps the waker from here on: the calls that drive it leave it. An error is a panic of a waker, and there is none yet.
        if let Err(panics) = wheel.poll_timers(Instant::now(), &Waker::from(sooner.clone())) {
            panics.resume();
        }
        let handle = wheel.handle();
        Self { wheel, handle, tick, next: Cell::new(Deadline::Never), sooner, told: Cell::new(Told::Nothing) }
    }

    /// The timers, for who waits on them.
    pub(crate) fn handle(&self) -> &TimerLocalHandle {
        &self.handle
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

    /// When the next timer is due, or before that.
    #[inline]
    fn next(&self) -> Deadline {
        if self.sooner.0.load(Relaxed) {
            self.look();
        }
        self.next.get()
    }

    /// Ask the wheel.
    fn look(&self) {
        self.sooner.0.store(false, Relaxed);
        self.next.set(self.wheel.next_wake().into());
    }

    /// The ring is about to sleep, until so many `completions` are there: see to it that the next timer ends that. Returns how long the sleep
    /// may last at most.
    #[inline]
    pub(crate) fn before_sleep(&self, bell: &Bell, completions: u32) -> Duration {
        match (self.next(), self.told.get()) {
            // The timer of the kernel is one completion. If it went off before the sleep began, that would wait for the others.
            (next, _) if completions > 1 => until(next),
            (Deadline::Never, Told::Nothing) => Duration::MAX,
            (next, Told::At(at)) if at <= next => Duration::MAX,
            (next, _) => self.tell(bell, next),
        }
    }

    #[cold]
    #[inline(never)]
    fn tell(&self, bell: &Bell, next: Deadline) -> Duration {
        let left = until(next);
        // Not for a moment only: to limit the sleep costs no entry and no completion.
        if left >= self.tick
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
        let next = self.next();
        let Deadline::At(time) = next else { return };
        if matches!(self.told.get(), Told::At(at) if at <= next) {
            return;
        }
        if Instant::now() >= time {
            self.wake();
        }
    }

    /// Wake those that are due. A panic of a waker goes on, once the others are woken.
    #[cold]
    #[inline(never)]
    fn wake(&self) {
        let fired = self.wheel.fire_due(Instant::now());
        self.look();
        if let Err(panics) = fired {
            go_on(panics);
        }
    }

    /// Nobody drives the ring any more: wake the tasks that wait, which find that out.
    /// A panic of a waker goes on, once all are woken.
    pub(crate) fn close(&self) {
        self.next.set(Deadline::Never);
        if let Err(panics) = self.wheel.stop() {
            go_on(panics);
        }
    }
}
