//! A timer of the kernel that stays.

use std::{
    cell::{Cell, UnsafeCell},
    io,
    rc::Rc,
    time::Duration,
};

use gatotkaca_iouring_contracts::{
    builder::SqPoll,
    completion::{Completion, Completions},
    errors::RingError,
};
use io_uring::{
    opcode,
    squeue::{Entry, Flags},
    types::{TimeoutFlags, Timespec},
};

use crate::ring::{Handle, Token};

/// Goes off again and again, each time after the time it is set to, until that is changed (`IORING_TIMEOUT_MULTISHOT`): one entry in one
/// slot of the ring, however often. It is for whoever keeps many timers and has the next of them end the sleep of the ring.
///
/// The slot is taken when this is made and kept until the ring is closed, also while it is not set. The shutdown of the ring does not wait
/// for it.
pub struct Alarm {
    ring: Handle,
    inbox: Token,
    state: Rc<State>,
}

/// What the inbox holds, and so what lives as long as the ring.
struct State {
    /// The kernel reads it when an entry is submitted. An entry that was queued before then reads what is there last.
    time: UnsafeCell<Timespec>,
    /// The entry is queued or in the kernel.
    runs: Cell<bool>,
    owner: Rc<dyn Completions>,
}

impl Completions for State {
    fn completed(&self, completion: Completion) {
        // The answer to a change that missed: the alarm was just going off, or is over. The kernel tells of that as well.
        if [-libc::ENOENT, -libc::EALREADY].contains(&completion.res) {
            return;
        }
        if !completion.more() {
            self.runs.set(false);
        }
        self.owner.completed(completion);
    }
}

impl Alarm {
    /// One that is not set. `owner` hears each time it goes off (`ETIME`). A completion without `more` says that it is over, for want of
    /// room in the completion queue, say: then it has to be set again.
    ///
    /// Refused with `InvalidInput` on a ring with [`SqPoll`], where the kernel can read the time at any moment.
    pub fn new(ring: &Handle, owner: Rc<dyn Completions>) -> io::Result<Self> {
        if ring.settings().sq_poll != SqPoll::Off {
            return Err(RingError::InvalidArgument.into());
        }
        let state = Rc::new(State { time: UnsafeCell::new(Timespec::new()), runs: Cell::new(false), owner });
        Ok(Self { ring: ring.clone(), inbox: ring.open_inbox(state.clone())?, state })
    }

    /// Go off `time` after the kernel hears of this, which is when the ring is next driven, and again each time that is over. Not less often
    /// than the ring takes completions: each time is one. If it is just going off, that comes first, and then it has to be set again.
    pub fn set(&self, time: Duration) -> io::Result<()> {
        // SAFETY: nothing here refers to it, and the kernel reads it only while this thread submits.
        unsafe { *self.state.time.get() = Timespec::from(time.min(LONGEST)) };
        let time = self.state.time.get().cast_const();
        let entry = if self.state.runs.get() { change(self.inbox, time) } else { start(time) };
        // SAFETY: the time lives in the state, which the inbox keeps until the ring is closed. After that nobody submits what is queued.
        unsafe { self.ring.start_for_inbox(self.inbox, entry) }?;
        self.state.runs.set(true);
        Ok(())
    }
}

/// The kernel counts nanoseconds from the start of the machine, with a sign. This is far from the end of that: 100 years.
const LONGEST: Duration = Duration::from_secs(100 * 365 * 24 * 3600);

fn start(time: *const Timespec) -> Entry {
    opcode::Timeout::new(time).flags(TimeoutFlags::MULTISHOT).build()
}

/// Always from now on: the kernel takes an absolute time here too, and would then go off without end, as it stays in the past.
fn change(alarm: Token, time: *const Timespec) -> Entry {
    opcode::TimeoutUpdate::new(alarm.user_data(), time).build().flags(Flags::SKIP_SUCCESS)
}
