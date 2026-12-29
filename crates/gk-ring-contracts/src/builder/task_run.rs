//! When the kernel finishes the work of completions.

/// When the kernel finishes the work of completions, which it does on the thread of the ring.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskRun {
    /// When the thread asks for completions (`IORING_SETUP_DEFER_TASKRUN`). The least interruption.
    Deferred,
    /// At the next system call of the thread, whichever it is (`IORING_SETUP_COOP_TASKRUN`).
    Cooperative,
    /// At once: the kernel interrupts the thread. Completions are there without a system call, at the cost of the rest.
    Immediate,
}
