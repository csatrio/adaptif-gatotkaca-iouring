//! Where the ring puts it all.

use std::{any::Any, io, rc::Weak, task::Waker};

use super::{Idle, Missed, Place, Steps, Work};
use crate::errors::RingError;

/// What the ring hands on: the work it finds, and what to do when the submission queue is full or every slot is in use. A scheduler
/// implements it, and does the work later, in the order it came.
pub trait WorkQueue {
    /// Keep `work` for later. Called while the ring's state is borrowed, also while an operation is started: running the work
    /// or using the ring from here panics.
    fn push(&self, work: Work);

    /// Ask the kernel again to cancel what `id` names, with `Ring::cancel_again` of `gatotkaca-iouring-core`: it is in flight, but the cancel found
    /// nothing or had no room in the queue. `missed` says whether that can last: then not at once. What ended meanwhile is left alone. If this
    /// does nothing, as it does unless implemented, what was to be cancelled runs to its own end, if it has one.
    ///
    /// Called like [`push`](Self::push), and with the same rules.
    fn cancel_later(&self, id: u64, missed: Missed) {
        let _ = (id, missed);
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

    /// The timers of the ring, for tasks on its thread: a `TimerLocalHandle` of the crate `adaptif-gatotkaca-timers`, which this one
    /// cannot name, as it has no dependencies. Anything else, as unless implemented, is no timers. Used while the ring's state is free.
    fn timers(&self) -> &dyn Any {
        &()
    }

    /// Whether anything waits in line. While it does, a new operation goes behind it and takes no slot.
    fn has_line(&self) -> bool {
        false
    }
}
