//! What completions leave to do. The ring finds it, a scheduler does it.

use std::{
    io,
    rc::{Rc, Weak},
    task::Waker,
    time::Duration,
};

use crate::{
    completion::{Completion, Completions},
    errors::RingError,
    timer::{NoTimers, Timers},
};

/// Something a completion left to do. It runs code of a caller, so it is done while the ring's state is free.
///
/// The kernel is done with what is in it: dropping it unused is safe, but a task then never wakes, an owner never hears, or a
/// file that an operation opened stays open.
#[must_use = "a task waits for this"]
pub enum Work {
    /// Wake the task whose operation completed with this result.
    Wake(Waker, i32),
    /// Tell an owner of its completion.
    Deliver(Rc<dyn Completions>, Completion),
    /// Release what the result and flags of an operation carry whose future was dropped.
    Discard(Box<dyn Abandoned>, i32, u32),
}

impl Work {
    /// Do it. `wake` wakes the task, and is told the result of its operation.
    pub fn run(self, wake: impl FnOnce(Waker, i32)) {
        match self {
            Self::Wake(waker, res) => wake(waker, res),
            Self::Deliver(owner, completion) => owner.completed(completion),
            Self::Discard(data, res, flags) => data.discard(res, flags),
        }
    }
}

/// What taking one completion off the queue brought.
#[must_use = "a task can wait for the work"]
pub enum Reaped {
    /// There was no completion.
    Empty,
    /// One that leaves nothing to do.
    Nothing,
    /// One that leaves this to do.
    Work(Work),
    /// The answer to a cancel that did not find its target, which is in flight all the same. What it leaves to do is said at
    /// [`WorkQueue::cancel_later`], which is called with this id where the completions are not taken one at a time.
    Cancel(u64),
}

/// The data of an operation whose future was dropped, kept until the kernel is done with it.
pub trait Abandoned {
    /// Release what the result carries, and the data itself.
    fn discard(self: Box<Self>, res: i32, flags: u32);
}

/// The steps of a ring that make room in its submission queue. Each does one thing once and says how it went: whether to try
/// again is for the caller.
pub trait Steps {
    /// How many more entries fit in the submission queue. None once the ring is closed.
    fn room(&self) -> usize;
    /// Hand the queued entries to the kernel, without waiting. On an error those it did not take stay queued.
    fn submit(&self) -> io::Result<()>;
    /// Sleep until the submission queue has room for one entry, if a thread of the kernel takes the entries off it
    /// ([`SqPoll`](crate::builder::SqPoll)). Without one there is nothing to wait for, and this does nothing. A signal is the error
    /// `EINTR`.
    fn wait_for_room(&self) -> io::Result<()>;
    /// Take every completion off the queue, and [`push`](WorkQueue::push) what it leaves to do. Returns how many there were.
    fn reap(&self) -> usize;
}

/// What waits between the ring and the kernel at one moment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Backlog {
    /// Entries in the submission queue that the kernel did not take yet.
    pub entries: usize,
    /// The kernel has work of completions left that it does when it is entered. It tells only with `TaskRun::Deferred` and
    /// `TaskRun::Cooperative`.
    pub task_work: bool,
    /// The completion queue was full: the kernel keeps completions until it is entered.
    pub overflow: bool,
}

/// Where an operation stands that waits for a slot of the ring, or an entry that offers its own.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Place {
    /// It did not wait before, or offers none.
    #[default]
    New,
    /// The number it was given. It can have lost its place since, because it was woken or asked.
    Number(u64),
}

/// An entry in flight that nobody needs at times, and that can be started again, such as a multishot receive while no task receives. It keeps its
/// slot all the same, and offers it with [`WorkQueue::offer_slot`].
pub trait Idle: 'static {
    /// An operation waits for a slot. If still nobody needs the entry, have it cancelled. Returns whether it is ending, so that its slot will be free
    /// soon. If not, the offer is over.
    ///
    /// Called while the ring's state is free.
    fn stop_if_idle(&self) -> bool;
}

/// What the ring hands on: the work it finds, and what to do when the submission queue is full or every slot is in use. A scheduler
/// implements it, and does the work later, in the order it came.
pub trait WorkQueue {
    /// Keep `work` for later. Called while the ring's state is borrowed, also while an operation is started: running the work
    /// or using the ring from here panics.
    fn push(&self, work: Work);

    /// Ask the kernel again to cancel what `id` names, with `Ring::cancel_again` of `gk-ring-core`: it is in flight, but the cancel found
    /// nothing or had no room in the queue. That can last, so not at once each time. What ended meanwhile is left alone. If this does
    /// nothing, as it does unless implemented, what was to be cancelled runs to its own end, if it has one.
    ///
    /// Called like [`push`](Self::push), and with the same rules.
    fn cancel_later(&self, id: u64) {
        let _ = id;
    }

    /// `entries` more are to be queued, for something that is started or cancelled, and the submission queue has not that much
    /// room. Make some with the steps of `ring`, or do nothing, as this does unless implemented: what does not fit after the call
    /// is refused with `EBUSY`. An error refuses it too.
    ///
    /// Called once for each, while the ring's state is free.
    fn make_room(&self, ring: &dyn Steps, entries: usize) -> io::Result<()> {
        let _ = (ring, entries);
        Ok(())
    }

    /// The task of `waker` polled an operation that waits for a slot, as every slot is in use or others wait already. Keep a place
    /// in line for it, or the one it has, and wake the task once there is a free slot: it then tries to start. Returns the place.
    /// An error refuses the operation, as this does unless implemented.
    ///
    /// Called while the ring's state is free.
    fn wait_in_line(&self, place: Place, waker: &Waker) -> Result<Place, RingError> {
        let _ = (place, waker);
        Err(RingError::TooManyInFlight)
    }

    /// The operation of `place` started, or was dropped: it waits no longer.
    fn leave_line(&self, place: Place) {
        let _ = place;
    }

    /// `owner` has an entry in flight that nobody needs at the moment. Ask it to stop when operations wait for a slot and none is free. Returns the
    /// place of the offer, or [`Place::New`] if nobody will ask, as this does unless implemented.
    ///
    /// It is an offer until the owner says no or takes it back with [`withdraw_slot`](Self::withdraw_slot): not when it is needed again meanwhile.
    /// Called while the ring's state is free.
    fn offer_slot(&self, owner: Weak<dyn Idle>) -> Place {
        let _ = owner;
        Place::New
    }

    /// The entry that was offered at `place` has ended. To be called for each that has, also after it was asked to stop: until then its slot counts
    /// as one that will be free soon.
    fn withdraw_slot(&self, place: Place) {
        let _ = place;
    }

    /// The timers of the ring, for tasks on its thread. There are none unless implemented. Used while the ring's state is free.
    fn timers(&self) -> &dyn Timers {
        &NoTimers
    }

    /// Whether anything waits in line. While it does, a new operation goes behind it and takes no slot.
    fn has_line(&self) -> bool {
        false
    }
}

/// How to wait for completions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Wait {
    /// Sleep until this many completions are there.
    pub completions: u32,
    /// After this long, one completion is enough (`IORING_FEAT_MIN_TIMEOUT`). Zero: no such limit.
    pub at_most: Duration,
}

impl Default for Wait {
    fn default() -> Self {
        Self { completions: 1, at_most: Duration::ZERO }
    }
}
