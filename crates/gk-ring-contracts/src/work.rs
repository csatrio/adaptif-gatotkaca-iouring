//! What completions leave to do. The ring finds it, a scheduler does it.

use std::{rc::Rc, task::Waker, time::Duration};

use crate::completion::{Completion, Completions};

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

/// The data of an operation whose future was dropped, kept until the kernel is done with it.
pub trait Abandoned {
    /// Release what the result carries, and the data itself.
    fn discard(self: Box<Self>, res: i32, flags: u32);
}

/// Where the ring puts the work it finds. A scheduler implements it, and does the work later, in the order it came.
pub trait WorkQueue {
    /// Keep `work` for later. Called while the ring's state is borrowed, also while an operation is started: running the work
    /// or using the ring from here panics.
    fn push(&self, work: Work);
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
