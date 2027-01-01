//! The scheduler of a ring: it decides when a [`Ring`] of [`gatotkaca_iouring_core`] enters the kernel, whether to try again when the kernel
//! or a queue has no room, how long to sleep, and does what completions leave to do, in the order they came. There is no executor: tasks are woken, not run.
//!
//! # Example
//!
//! ```
//! use std::{pin::pin, sync::{Arc, atomic::{AtomicBool, Ordering}}, task::{Context, Poll, Wake, Waker}};
//! use gatotkaca_iouring_core::fs;
//! use gatotkaca_iouring_scheduler::Scheduler;
//!
//! /// Says that the task can go on.
//! struct Ready(AtomicBool);
//!
//! impl Wake for Ready {
//!     fn wake(self: Arc<Self>) {
//!         self.0.store(true, Ordering::Release);
//!     }
//! }
//!
//! let ring = Scheduler::new(64)?;
//! let mut task = pin!(async {
//!     let file = fs::open(&ring, "Cargo.toml", &fs::OpenOptions::new().read(true)).await?;
//!     let (result, buf) = fs::read_at(&ring, &file, Vec::with_capacity(9), 0).await;
//!     result.map(|_| buf)
//! });
//!
//! // The smallest executor: poll the task when it is woken, else let the ring wait.
//! let ready = Arc::new(Ready(AtomicBool::new(true)));
//! let waker = Waker::from(ready.clone());
//! let text = loop {
//!     if !ready.0.swap(false, Ordering::Acquire) {
//!         ring.park()?;
//!     } else if let Poll::Ready(text) = task.as_mut().poll(&mut Context::from_waker(&waker)) {
//!         break text?;
//!     }
//! };
//! assert_eq!(text, b"[package]");
//! # Ok::<(), std::io::Error>(())
//! ```

mod cancels;
mod extension;
mod idle;
mod line;
pub mod timers;

use std::{
    any::Any,
    cell::{Cell, RefCell},
    collections::VecDeque,
    fmt, io,
    mem::ManuallyDrop,
    ops::Deref,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    rc::{Rc, Weak},
    task::Waker,
    time::{Duration, Instant},
};

use cancels::Cancels;
pub use extension::{Entered, Extension, Round};
pub use gatotkaca_iouring_contracts::builder::{GkRingBuilder, IoPoll, SqPoll, TaskRun};
use gatotkaca_iouring_contracts::{
    errors::RingError,
    work::{Idle, Missed, Place, Reaped, Steps, Wait, Work, WorkQueue},
};
use gatotkaca_iouring_core::ring::{Handle, Ring};
use idle::Offers;
use line::Line;
use timers::{Bell, Wakeups};

/// What the ring hands on.
struct Pending<X> {
    /// What completions leave to do that were reaped where it could not be done at once, in the order they came. Mostly empty: the
    /// others stay in the queue of the ring until [`Scheduler::deliver`] takes them.
    work: RefCell<VecDeque<Work>>,
    /// While false, `work` is empty: looked at for every completion, where borrowing the queue would show.
    early: Cell<bool>,
    /// The operations for which the ring had no slot.
    line: Line,
    /// The entries that can be stopped for them.
    offers: Offers,
    /// What the kernel did not find when it was to be cancelled.
    cancels: Cancels,
    /// The timers of the tasks. The inbox of the kernel's timer has it too.
    timers: Rc<Wakeups>,
    /// For [`Round::early_submits`].
    early_submits: Cell<u32>,
    /// The setting of that name.
    full_queue_submits: u32,
    /// The setting `sq_poll` is on: a thread of the kernel takes the entries, some time after they were submitted.
    sq_poll: bool,
    /// To be told before a full queue is submitted. Weak, because handles can outlive the scheduler and keep this: the extension goes
    /// with the scheduler, and may have a handle itself.
    extension: Weak<X>,
}

impl<X: Extension> WorkQueue for Pending<X> {
    fn push(&self, work: Work) {
        self.work.borrow_mut().push_back(work);
        self.early.set(true);
    }

    fn cancel_later(&self, id: u64, missed: Missed) {
        self.cancels.add(id, missed);
    }

    fn make_room(&self, ring: &dyn Steps, entries: usize) -> io::Result<()> {
        if self.full_queue_submits == 0 {
            return Ok(());
        }
        if let Some(extension) = self.extension.upgrade() {
            extension.publish();
        }
        if self.sq_poll {
            self.early_submits.set(self.early_submits.get().saturating_add(1));
            return wait_for_room(ring, entries);
        }
        for _ in 0..self.full_queue_submits {
            self.early_submits.set(self.early_submits.get().saturating_add(1));
            submit_all(ring)?;
            if ring.room() >= entries {
                break;
            }
        }
        Ok(())
    }

    fn wait_in_line(&self, place: Place, waker: &Waker) -> Result<Place, RingError> {
        Ok(self.line.wait(place, waker))
    }

    fn leave_line(&self, place: Place) {
        self.line.leave(place);
    }

    fn offer_slot(&self, owner: Weak<dyn Idle>) -> Place {
        self.offers.add(owner)
    }

    fn withdraw_slot(&self, place: Place) {
        self.offers.withdraw(place);
    }

    fn timers(&self) -> &dyn Any {
        self.timers.handle()
    }

    fn has_line(&self) -> bool {
        self.line.len() > 0
    }
}

impl<X> Pending<X> {
    fn is_empty(&self) -> bool {
        self.work.borrow().is_empty()
    }
}

/// Dropped only when a piece of work panics: what the ring still has goes to the queue of work, where `park` sees that it must not
/// sleep.
struct Rest<'a>(&'a Ring);

impl Drop for Rest<'_> {
    fn drop(&mut self) {
        self.0.reap();
    }
}

/// Hand the queued entries to the kernel, without waiting. If it has no room (`EBUSY`) or memory (`EAGAIN`), reap and try again,
/// for as long as that brings something.
fn submit_all(ring: &(impl Steps + ?Sized)) -> io::Result<()> {
    loop {
        match ring.submit() {
            Err(error) if is_out_of_room(&error) => {
                if ring.reap() == 0 {
                    return Err(error);
                }
            }
            result => return unless_signal(result),
        }
    }
}

/// Wait until the thread of the kernel took so much off the queue that `entries` more fit. It takes all that is there, so this ends; if
/// there is no thread any more, the submit fails.
fn wait_for_room(ring: &dyn Steps, entries: usize) -> io::Result<()> {
    loop {
        submit_all(ring)?;
        match ring.room() {
            room if room >= entries => return Ok(()),
            0 => unless_signal(ring.wait_for_room())?,
            // The kernel tells only when a full queue has room again. This one is just being worked on.
            _ => std::thread::yield_now(),
        }
    }
}

/// A signal is no error: what the kernel did not take stays queued, for the next time.
fn unless_signal(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::Interrupted => Ok(()),
        result => result,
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
    ring: Ring,
    pending: Rc<Pending<X>>,
    bell: Bell,
    /// Dropped after the ring, so it can own memory registered with it; not at all if the kernel is not done ([`Closing`]).
    extension: Rc<X>,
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
    fn deliver(&self) -> usize {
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
    fn hold(&self) {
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
    fn drain(&self) {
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

/// Whether the kernel took nothing for want of memory (`EAGAIN`) or of room for completions (`EBUSY`).
fn is_out_of_room(error: &io::Error) -> bool {
    matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::ResourceBusy)
}

/// Closes the ring at the end of the shutdown, also if that panics. What the kernel is not done with can use memory of the extension:
/// that is then never dropped.
struct Closing<'a, X: Extension>(&'a Scheduler<X>);

impl<X: Extension> Drop for Closing<'_, X> {
    fn drop(&mut self) {
        // Held before the ring closes, which drops wakers: code that can panic.
        let extension = ManuallyDrop::new(self.0.extension.clone());
        if self.0.ring.close() == 0 {
            drop(ManuallyDrop::into_inner(extension));
        }
    }
}

/// Tells all that still wait that the ring is closed, also if the shutdown panics or one of them does: there is no next call that would go
/// on with the others.
struct Farewell<'a, X: Extension>(&'a Scheduler<X>);

impl<X: Extension> Drop for Farewell<'_, X> {
    fn drop(&mut self) {
        let (scheduler, pending) = (self.0, &self.0.pending);
        let mut panics = Vec::new();
        // What panics here while the thread already does would end the process.
        let mut keep = |ended: std::thread::Result<()>| panics.extend(ended.err());
        // Nothing can be added any more. The ring left a piece for each that waited for something in flight, as it closed.
        while !pending.is_empty() {
            keep(catch_unwind(AssertUnwindSafe(|| _ = scheduler.deliver())));
        }
        for _ in 0..pending.line.len() {
            keep(catch_unwind(AssertUnwindSafe(|| pending.line.wake(1))));
        }
        // It wakes all, also behind one that panics, and what that panicked with is handed on as the others are.
        keep(catch_unwind(AssertUnwindSafe(|| pending.timers.close())));
        // The first is the one that would have come without the others.
        if let Some(first) = panics.into_iter().next()
            && !std::thread::panicking()
        {
            resume_unwind(first);
        }
    }
}

impl<X: Extension> Drop for Scheduler<X> {
    fn drop(&mut self) {
        // Dropped in the opposite order: the ring is closed first.
        let _farewell = Farewell(self);
        let _closing = Closing(self);
        self.extension.shutdown(&self.ring);
        self.hold();
        self.drain();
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

#[cfg(test)]
mod tests {
    use std::io::ErrorKind::{self, Interrupted, InvalidInput, ResourceBusy, WouldBlock};

    use super::*;

    /// A ring that answers as it is told: each submit with the next error or with success, each reap with the next number.
    struct Script {
        submits: RefCell<VecDeque<Result<(), ErrorKind>>>,
        reaps: RefCell<VecDeque<usize>>,
        /// The room there is after each submit.
        room: usize,
    }

    impl Steps for Script {
        fn room(&self) -> usize {
            self.room
        }

        fn submit(&self) -> io::Result<()> {
            let Some(answer) = self.submits.borrow_mut().pop_front() else { panic!("one submit too many") };
            answer.map_err(io::Error::from)
        }

        fn wait_for_room(&self) -> io::Result<()> {
            panic!("nothing takes the entries by itself");
        }

        fn reap(&self) -> usize {
            let Some(count) = self.reaps.borrow_mut().pop_front() else { panic!("one reap too many") };
            count
        }
    }

    fn script(room: usize, submits: &[Result<(), ErrorKind>], reaps: &[usize]) -> Script {
        Script { submits: RefCell::new(submits.iter().copied().collect()), reaps: RefCell::new(reaps.iter().copied().collect()), room }
    }

    fn pending(full_queue_submits: u32) -> Pending<()> {
        Pending {
            work: RefCell::default(),
            early: Cell::new(false),
            line: Line::default(),
            offers: Offers::new(true),
            cancels: Cancels::default(),
            timers: Rc::new(Wakeups::new(Duration::ZERO)),
            early_submits: Cell::new(0),
            full_queue_submits,
            sq_poll: false,
            extension: Weak::new(),
        }
    }

    impl Script {
        /// The whole script was played.
        fn done(&self) -> bool {
            self.submits.borrow().is_empty() && self.reaps.borrow().is_empty()
        }
    }

    #[test]
    fn p3_a_submit_is_tried_again_only_while_reaping_brings_something() {
        for (submits, reaps, expected) in [
            (&[Ok(())][..], &[][..], Ok(())),
            (&[Err(ResourceBusy), Err(WouldBlock), Ok(())], &[3, 1], Ok(())),
            (&[Err(ResourceBusy), Err(ResourceBusy)], &[3, 0], Err(ResourceBusy)),
            (&[Err(WouldBlock)], &[0], Err(WouldBlock)),
            (&[Err(Interrupted)], &[], Ok(())),
            (&[Err(InvalidInput)], &[], Err(InvalidInput)),
        ] {
            let ring = script(0, submits, reaps);
            assert_eq!((submit_all(&ring).map_err(|error| error.kind()), ring.done()), (expected, true), "{submits:?}");
        }
    }

    #[test]
    fn p2_room_is_made_only_as_often_as_set() {
        for (allowed, room, submits, expected) in [
            (0, 0, &[][..], Ok(())),
            (8, 2, &[Ok(())], Ok(())),
            (3, 1, &[Ok(()), Ok(()), Ok(())], Ok(())),
            (3, 2, &[Err(InvalidInput)], Err(InvalidInput)),
        ] {
            let ring = script(room, submits, &[]);
            let made = pending(allowed).make_room(&ring, 2).map_err(|error| error.kind());
            assert_eq!((made, ring.done()), (expected, true), "{allowed} {submits:?}");
        }
    }
}
