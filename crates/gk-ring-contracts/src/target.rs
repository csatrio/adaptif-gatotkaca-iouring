//! How an operation names its file.

use std::os::fd::RawFd;

/// How an entry names a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Target {
    /// By file descriptor.
    Fd(RawFd),
    /// By slot of the ring's registered file table.
    Fixed(u32),
}

/// A file an operation can work on. The operation keeps the value until the kernel is done.
///
/// A type for registered files implements this, and every operation of this crate accepts it.
///
/// # Safety
/// What [`target`](Self::target) names must be open, and stay the same open file, while the value lives.
pub unsafe trait AsTarget: Unpin + 'static {
    /// The file.
    fn target(&self) -> Target;
}
