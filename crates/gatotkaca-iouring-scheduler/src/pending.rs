//! What the ring hands on: the queue of work, the line for a slot, the offers to stop, the cancels and the timers.

use std::{
    any::Any,
    cell::{Cell, RefCell},
    collections::VecDeque,
    io,
    rc::{Rc, Weak},
    task::Waker,
};

use gatotkaca_iouring_contracts::{
    errors::RingError,
    work::{Idle, Missed, Place, Steps, Work, WorkQueue},
};

use crate::Extension;
use crate::cancels::Cancels;
use crate::idle::Offers;
use crate::line::Line;
use crate::submit::{submit_all, wait_for_room};
use crate::timers::Wakeups;

/// What the ring hands on.
pub(crate) struct Pending<X> {
    /// What completions leave to do that were reaped where it could not be done at once, in the order they came. Mostly empty: the
    /// others stay in the queue of the ring until [`Scheduler::deliver`](crate::Scheduler::deliver) takes them.
    pub(crate) work: RefCell<VecDeque<Work>>,
    /// While false, `work` is empty: looked at for every completion, where borrowing the queue would show.
    pub(crate) early: Cell<bool>,
    /// The operations for which the ring had no slot.
    pub(crate) line: Line,
    /// The entries that can be stopped for them.
    pub(crate) offers: Offers,
    /// What the kernel did not find when it was to be cancelled.
    pub(crate) cancels: Cancels,
    /// The timers of the tasks. The inbox of the kernel's timer has it too.
    pub(crate) timers: Rc<Wakeups>,
    /// For [`Round::early_submits`](crate::Round::early_submits).
    pub(crate) early_submits: Cell<u32>,
    /// The setting of that name.
    pub(crate) full_queue_submits: u32,
    /// The setting `sq_poll` is on: a thread of the kernel takes the entries, some time after they were submitted.
    pub(crate) sq_poll: bool,
    /// To be told before a full queue is submitted. Weak, because handles can outlive the scheduler and keep this: the extension goes
    /// with the scheduler, and may have a handle itself.
    pub(crate) extension: Weak<X>,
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
    pub(crate) fn is_empty(&self) -> bool {
        self.work.borrow().is_empty()
    }
}
