//! What a full submission queue needs.

use std::io;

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
    /// Take every completion off the queue, and [`push`](super::WorkQueue::push) what it leaves to do. Returns how many there were.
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
