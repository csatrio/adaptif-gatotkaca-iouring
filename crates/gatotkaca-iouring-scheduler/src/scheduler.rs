//! The scheduler of a ring: building it, submitting, parking and delivering the completions.

use std::{
    cell::{Cell, RefCell},
    fmt, io,
    ops::Deref,
    rc::Rc,
    time::{Duration, Instant},
};

use gatotkaca_iouring_contracts::{
    builder::{GkRingBuilder, IoPoll, SqPoll, TaskRun},
    work::{Reaped, Wait, Work},
};
use gatotkaca_iouring_core::ring::{Handle, Ring};

use crate::cancels::Cancels;
use crate::extension::{Entered, Extension, Round};
use crate::idle::Offers;
use crate::line::Line;
use crate::pending::Pending;
use crate::submit::{is_out_of_room, submit_all, unless_signal};
use crate::timers::{Bell, Wakeups};

/// Dropped only when a piece of work panics: what the ring still has goes to the queue of work, where `park` sees that it must not
/// sleep.
struct Rest<'a>(&'a Ring);

impl Drop for Rest<'_> {
    fn drop(&mut self) {
        self.0.reap();
    }
}

/// A ring and what drives it. It derefs to the [`Handle`] that starts operations.
///
/// Whoever owns it runs the loop: poll the tasks that are ready, then [`submit`](Self::submit) if some are still ready,
/// else [`park`](Self::park). Tasks are woken from inside these calls.
///
/// The ring has a fixed number of slots for what is open ([`completions`](GkRingBuilder#structfield.completions)). Operations beyond
/// that wait here, in the order they were first polled, and their tasks are woken when slots are free. For them it stops multishot entries that
/// nobody needs at the moment ([`stop_idle_multishot`](GkRingBuilder#structfield.stop_idle_multishot)).
///
/// Dropping it cancels what is in flight and waits for the kernel to finish, for as long as
/// the setting [`shutdown_wait`](GkRingBuilder#structfield.shutdown_wait) says. Tasks that wait are woken
/// and find the result. Memory the kernel might still use after that is leaked, and the extension too, whose memory it can be. Who still
/// waits for something in flight then is woken or told as well ([`Work::Lost`], [`Work::Close`]): it never completes, and
/// [`Handle::is_closed`] says why.
pub struct Scheduler<X: Extension = ()> {
    /// Closes itself when dropped, also after a panic in `Drop::drop`.
    pub(crate) ring: Ring,
    pub(crate) pending: Rc<Pending<X>>,
    pub(crate) bell: Bell,
    /// Dropped after the ring, so it can own memory registered with it; not at all if the kernel is not done ([`Closing`]).
    pub(crate) extension: Rc<X>,
}

impl Scheduler {
    /// A ring with room for `entries` entries between two submits, and every other setting at its default.
    pub fn new(entries: u32) -> io::Result<Self> {
        Self::build(&GkRingBuilder::new().entries(entries), ())
    }
}

impl<X: Extension> Scheduler<X> {
    /// Build a ring and drive it with an extension; `()` is none. The extension can change the settings
    /// ([`Extension::settings`]).
    pub fn build(settings: &GkRingBuilder, extension: X) -> io::Result<Self>
    where
        X: 'static,
    {
        let settings = extension.settings(settings.clone());
        let extension = Rc::new(extension);
        let pending = Rc::new(Pending {
            work: RefCell::default(),
            early: Cell::new(false),
            line: Line::default(),
            offers: Offers::new(settings.stop_idle_multishot),
            cancels: Cancels::new(settings.cancel_retry),
            timers: Rc::new(Wakeups::new(settings.timer_tick)),
            early_submits: Cell::new(0),
            full_queue_submits: settings.full_queue_submits,
            sq_poll: settings.sq_poll != SqPoll::Off,
            extension: Rc::downgrade(&extension),
        });
        let ring = Ring::build(&settings, pending.clone())?;
        // With `IoPoll` the kernel has no timers, and with `SqPoll` it could read the time while it is being changed. Only a `Deferred` ring takes
        // the completions of its timer when it is driven: the others would find one for each time that it went off while the thread was busy.
        let fits = settings.task_run == TaskRun::Deferred && settings.sq_poll == SqPoll::Off && settings.io_poll == IoPoll::Off;
        let slot = settings.timer_slot && fits && ring.free_slots(2) == 2;
        let bell = pending.timers.bell(&ring, slot);
        let this = Self { ring, pending, bell, extension };
        this.extension.attached(&this.ring)?;
        // With `SqPoll` the first entry can reach the kernel without anybody entering it.
        this.extension.publish();
        Ok(this)
    }

    /// The extension.
    pub fn extension(&self) -> &X {
        &self.extension
    }

    /// Submit what is queued and deliver the completions that are there. Never waits. Enters the kernel only if there is
    /// a reason to.
    pub fn submit(&self) -> io::Result<()> {
        self.extension.before_enter(&self.ring);
        self.submit_queued()
    }

    fn submit_queued(&self) -> io::Result<()> {
        self.cancel_again();
        self.extension.publish();
        let (entered, result) = if self.ring.needs_submit() { (Entered::Submit, submit_all(&self.ring)) } else { (Entered::No, Ok(())) };
        self.pending.timers.entered(&self.ring);
        self.end_round(entered, result)
    }

    /// Deliver the completions that are there, now that the kernel was entered with this `result`, and have further rounds if the
    /// extension wants some.
    #[inline]
    fn end_round(&self, entered: Entered, result: io::Result<()>) -> io::Result<()> {
        let mut round = self.finish_round(entered, 0);
        // An error is for the caller to see first.
        result?;
        while self.extension.again(&self.ring, round) && self.ring.needs_submit() {
            self.extension.before_enter(&self.ring);
            self.extension.publish();
            let result = submit_all(&self.ring);
            round = self.finish_round(Entered::Submit, round.repeats.saturating_add(1));
            result?;
        }
        Ok(())
    }

    #[inline]
    fn finish_round(&self, entered: Entered, repeats: u32) -> Round {
        let completions = self.deliver();
        self.admit();
        self.pending.timers.after_round();
        let round = Round { entered, completions, repeats, early_submits: self.pending.early_submits.take() };
        self.extension.after_reap(&self.ring, round);
        round
    }

    /// Submit what is queued, sleep until a completion arrives, and deliver what is there. Returns early on a signal.
    ///
    /// With nothing in flight nothing ends the sleep, unless an [`Extension`] arranges for it. While something cannot be cancelled yet, it
    /// returns now and then without a completion (setting [`cancel_retry`](GkRingBuilder#structfield.cancel_retry)).
    pub fn park(&self) -> io::Result<()> {
        self.park_timeout(Duration::MAX)
    }

    /// Like [`park`](Self::park), but sleep at most for `timeout`; `Duration::MAX` is no limit. That the time is over is not an
    /// error.
    pub fn park_timeout(&self, timeout: Duration) -> io::Result<()> {
        // Tasks that ran since the last call can have freed slots.
        let may_sleep = !self.admit() && self.pending.is_empty() && self.extension.before_sleep(&self.ring);
        self.extension.before_enter(&self.ring);
        if !may_sleep {
            return self.submit_queued();
        }
        let wait = self.extension.wait(self.ring.settings().wait);
        // A slot that will be free is one completion, and who waits for it cannot start what would bring the others.
        let wait = if self.pending.offers.any_stopping() { Wait::default() } else { wait };
        // The last of these: the hooks can have dropped something whose cancel found no room.
        let timeout = self.extension.limit(timeout).min(timeout).min(self.cancel_again());
        // Behind those hooks, as they can have registered a timer.
        let timeout = timeout.min(self.pending.timers.before_sleep(&self.bell, wait.completions));
        // Starting something in these hooks can have reaped completions, and dropping something can have freed a slot for one that waits.
        // What was asked to stop only now may have found no room for its cancel, which limits no sleep yet. And with a thread of the kernel, what
        // is waited for can be there without a system call.
        if self.admit() || !self.pending.is_empty() || (self.pending.sq_poll && self.ring.completions() >= wait.completions.max(1) as usize)
        {
            return self.submit_queued();
        }
        self.extension.publish();
        let result = self.ring.submit_and_wait(wait, timeout);
        // Before the hook, which can queue something.
        self.pending.timers.entered(&self.ring);
        let mut result = unless_signal(result);
        self.extension.after_wait(&self.ring);
        if self.ring.completions() > 0 && matches!(&result, Err(error) if is_out_of_room(error)) {
            // There is room once they are taken: the next call submits the rest.
            result = Ok(());
        }
        self.end_round(Entered::Wait, result)
    }

    /// Take the completions that are there and do what they leave to do, in the order they came. Each piece is taken out before it
    /// runs, so what it starts is free to use the ring, and a panic in one leaves the others for the next call. Returns how many there
    /// were.
    pub(crate) fn deliver(&self) -> usize {
        // Only what is there now, so that work which makes more work cannot keep the loop here.
        let count = self.pending.work.borrow().len() + self.ring.completions();
        let rest = Rest(&self.ring);
        let mut done = 0;
        while done < count {
            // What was reaped before is older than what the ring still has. The work itself can reap, so this is looked at each time.
            if self.pending.early.get() && self.deliver_early() {
                done += 1;
                continue;
            }
            match self.ring.reap_one() {
                Reaped::Work(work) => self.run(work),
                Reaped::Nothing => {}
                Reaped::Cancel(id, missed) => self.pending.cancels.add(id, missed),
                Reaped::Empty => break,
            }
            done += 1;
        }
        std::mem::forget(rest);
        done
    }

    /// Do the oldest piece of work that was reaped before, if there is one. Apart, so that the ordinary way stays short.
    #[cold]
    #[inline(never)]
    fn deliver_early(&self) -> bool {
        let first = self.pending.work.borrow_mut().pop_front();
        let Some(work) = first else {
            self.pending.early.set(false);
            return false;
        };
        self.run(work);
        true
    }

    #[inline]
    fn run(&self, work: Work) {
        work.run(|waker, res| self.extension.wake(waker, res));
    }

    /// Ask the kernel again to cancel what it did not find, if it is time to. Returns how long until the next time.
    #[inline]
    fn cancel_again(&self) -> Duration {
        if self.pending.cancels.any() { self.cancel_what_is_left() } else { Duration::MAX }
    }

    #[cold]
    fn cancel_what_is_left(&self) -> Duration {
        let (cancels, settings) = (&self.pending.cancels, self.ring.settings());
        let left = cancels.due_in(settings.cancel_retry);
        if !left.is_zero() {
            return left;
        }
        let mut due = cancels.take(settings.cancel_retry);
        while let Some(id) = due.next() {
            if self.ring.cancel_again(id).is_err() {
                // There is still no room. The next enter makes some, unless the kernel refuses that.
                return settings.shutdown_poll.min(settings.cancel_retry);
            }
            due.done();
        }
        drop(due);
        cancels.due_in(settings.cancel_retry)
    }

    /// Wake as many operations that wait for a slot as there are free slots, and have idle entries stopped for the others. Whether there was one
    /// to wake or to stop.
    fn admit(&self) -> bool {
        let waiting = self.pending.line.len();
        if waiting == 0 {
            return false;
        }
        let free = self.ring.free_slots(waiting);
        let stops = self.pending.offers.stop(waiting - free);
        self.pending.line.wake(free);
        free > 0 || stops
    }

    /// Drive the ring for as long as the extension wants what is in flight to go on.
    pub(crate) fn hold(&self) {
        let shutdown_poll = self.ring.settings().shutdown_poll;
        let start = Instant::now();
        while self.extension.hold_shutdown(&self.ring, start.elapsed()) {
            // What the kernel refuses can go later, and what is in flight goes on meanwhile. If it does not even let us wait, nothing
            // can come any more.
            if self.park_timeout(shutdown_poll).is_err() && self.wait(shutdown_poll).is_err() {
                return;
            }
        }
    }

    /// Sleep in the kernel until a completion is there, for at most `time`, without the entries that it just refused. Never
    /// `thread::sleep`: that would sleep over the completion.
    fn wait(&self, time: Duration) -> io::Result<()> {
        unless_signal(self.ring.wait(Wait::default(), time))
    }

    /// Cancel what is in flight and wait for the kernel to be done with it.
    pub(crate) fn drain(&self) {
        let GkRingBuilder { shutdown_wait, shutdown_poll, .. } = *self.ring.settings();
        let start = Instant::now();
        loop {
            let left = self.ring.shut_down();
            let asks_again_in = self.cancel_again();
            // Not a point in time to end at: `Duration::MAX` from now is none.
            let time_left = shutdown_wait.saturating_sub(start.elapsed());
            let mut finished = left == 0 || time_left.is_zero();
            self.extension.publish();
            if finished {
                // Messages to an inbox count as nothing in flight: this lets those that were sent come in. If it fails, they
                // are lost with the ring.
                let _ = submit_all(&self.ring);
            } else {
                // As in `hold`. What is still in flight when it does not let us wait is leaked.
                let time = shutdown_poll.min(time_left).min(asks_again_in);
                finished = unless_signal(self.ring.submit_and_wait(Wait::default(), time)).is_err() && self.wait(time).is_err();
            }
            self.deliver();
            if finished {
                return;
            }
        }
    }
}

impl<X: Extension> Deref for Scheduler<X> {
    type Target = Handle;

    fn deref(&self) -> &Handle {
        &self.ring
    }
}

impl<X: Extension> fmt::Debug for Scheduler<X> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scheduler").field("ring", &self.ring).finish_non_exhaustive()
    }
}
