//! The name of a file in an entry.

use std::os::fd::RawFd;

/// How an entry names a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    /// By file descriptor.
    Fd(RawFd),
    /// By slot of the ring's registered file table.
    Fixed(u32),
}
