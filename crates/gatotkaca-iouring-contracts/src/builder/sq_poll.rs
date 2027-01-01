//! A thread of the kernel that submits.

use std::time::Duration;

/// Whether a thread of the kernel looks for entries in the submission queue (`IORING_SETUP_SQPOLL`), so that starting operations takes
/// no system call.
///
/// The thread uses a whole core while it looks, so it needs one that the thread of the ring does not run on. It can run where the thread
/// that builds the ring can: if that is pinned to one core, both share it and get almost nothing done, unless this pins it to another.
///
/// It is no gain by itself: the entries go to another core and the completions come back. Operations that cost the kernel next to
/// nothing take longer this way. Measure it with yours.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqPoll {
    /// There is none: entries are handed over by a system call, many at a time.
    Off,
    /// There is one.
    On {
        /// After this long without entries it sleeps, and the next entries wake it with a system call. In milliseconds, rounded up, and
        /// at least one.
        idle: Duration,
    },
    /// There is one that runs only on one core.
    Pinned {
        /// As for [`On`](Self::On).
        idle: Duration,
        /// The number of the core. The kernel refuses to build the ring if there is none, or if it is not for this process.
        cpu: u32,
    },
}
