//! One thing to do, and what taking a completion brought.

use std::{rc::Rc, task::Waker};

use crate::completion::{Completion, Completions};

/// Something a completion left to do, or the end of the ring. It runs code of a caller, so it is done while the ring's state is free.
///
/// Dropping it unused is safe: the kernel is done with what is in it, or the ring keeps what it is not done with. But a task then never
/// wakes, an owner never hears, or a file that an operation opened stays open.
#[must_use = "a task waits for this"]
pub enum Work {
    /// Wake the task whose operation completed with this result.
    Wake(Waker, i32),
    /// Tell an owner of its completion.
    Deliver(Rc<dyn Completions>, Completion),
    /// Release what the result and flags of an operation carry whose future was dropped.
    Discard(Box<dyn Abandoned>, i32, u32),
    /// Wake the task whose operation was in flight when the ring was closed. It has no result and never ends: who polls it asks the ring
    /// whether it is closed.
    Lost(Waker),
    /// Tell an owner that the ring was closed before its last completion ([`Completions::closed`]).
    Close(Rc<dyn Completions>),
}

impl Work {
    /// Do it. `wake` wakes the task, and is told the result of its operation.
    pub fn run(self, wake: impl FnOnce(Waker, i32)) {
        match self {
            Self::Wake(waker, res) => wake(waker, res),
            Self::Deliver(owner, completion) => owner.completed(completion),
            Self::Discard(data, res, flags) => data.discard(res, flags),
            Self::Lost(waker) => waker.wake(),
            Self::Close(owner) => owner.closed(),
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
    /// [`WorkQueue::cancel_later`](super::WorkQueue::cancel_later), which is called with these where the completions are not taken one at a time.
    Cancel(u64, Missed),
}

/// Whether a cancel is to be asked for again without a pause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Missed {
    /// Nothing speaks against it: the kernel was not asked for want of room, or it did not find this target for the first time.
    First,
    /// It did not find this target before either. That can last.
    Again,
}

/// The data of an operation whose future was dropped, kept until the kernel is done with it.
pub trait Abandoned {
    /// Release what the result carries, and the data itself.
    fn discard(self: Box<Self>, res: i32, flags: u32);
}
