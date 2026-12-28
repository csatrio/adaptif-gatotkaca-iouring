//! How an operation names its file, and the counted file descriptor.

#[cfg(any(feature = "fs", feature = "net"))]
use std::os::fd::FromRawFd;
use std::{
    fmt, io,
    os::fd::{AsFd, AsRawFd, BorrowedFd, IntoRawFd, OwnedFd, RawFd},
};

use gk_ring_utils::{GkRingArc, gk_ring_arc, gk_ring_arc_struct};
use io_uring::{opcode, squeue::Entry, types};

use super::{Handle, Op, Operation};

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

/// Build an entry for a [`Target`]: `with_target!(file.target(), |fd| opcode::Read::new(fd, ptr, len).build())`.
///
/// `fd` is an `io_uring::types::Fd` or an `io_uring::types::Fixed`, which an opcode takes both.
#[macro_export]
macro_rules! with_target {
    ($target:expr, |$fd:ident| $entry:expr) => {
        match $target {
            $crate::ring::Target::Fd(raw) => {
                let $fd = $crate::io_uring::types::Fd(raw);
                $entry
            }
            $crate::ring::Target::Fixed(slot) => {
                let $fd = $crate::io_uring::types::Fixed(slot);
                $entry
            }
        }
    };
}

gk_ring_arc_struct! {
    /// The file behind a [`SharedFd`].
    struct OpenFile {
        fd: OwnedFd,
    }
}

/// An open file with a count of its handles; each operation in flight on it holds one.
///
/// The file is closed with `close(2)` when the last handle is dropped. [`close`](Self::close) closes it through the ring
/// and tells of an error.
///
/// Handles can go to other threads, for example to use one file from the rings of several threads.
#[derive(Clone)]
pub struct SharedFd(GkRingArc<OpenFile>);

impl SharedFd {
    /// Take over an open file: a `File`, a `TcpStream`, an `OwnedFd`.
    pub fn new(fd: impl Into<OwnedFd>) -> Self {
        Self(gk_ring_arc!(OpenFile { fd: fd.into() }))
    }

    /// The file descriptor itself, or this handle again if it is not the only one.
    pub fn try_into_owned(self) -> Result<OwnedFd, Self> {
        GkRingArc::try_unwrap(self.0).map(|file| file.fd).map_err(Self)
    }

    /// Close the file through the ring. This handle comes back if it is not the only one: another holder, or an operation
    /// in flight, still needs the file.
    ///
    /// The close happens also if the future is dropped.
    pub fn close(self, ring: &Handle) -> Result<Op<Close>, Self> {
        self.try_into_owned().map(|fd| ring.start(Close { fd: Some(fd) }))
    }
}

// SAFETY: the value holds the open file.
unsafe impl AsTarget for SharedFd {
    fn target(&self) -> Target {
        Target::Fd(self.0.fd.as_raw_fd())
    }
}

impl AsFd for SharedFd {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.fd.as_fd()
    }
}

impl AsRawFd for SharedFd {
    fn as_raw_fd(&self) -> RawFd {
        self.0.fd.as_raw_fd()
    }
}

impl fmt::Debug for SharedFd {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SharedFd").field(&self.0.fd).finish()
    }
}

/// The operation of [`SharedFd::close`].
#[derive(Debug)]
pub struct Close {
    /// Ours until the kernel answered that it took the descriptor.
    fd: Option<OwnedFd>,
}

impl Close {
    /// The kernel looked at the close. A cancelled one did not happen; any other result means that the descriptor is gone,
    /// as with `close(2)`.
    fn finish(mut self, result: io::Result<u32>) -> io::Result<()> {
        let cancelled = matches!(&result, Err(error) if error.raw_os_error() == Some(libc::ECANCELED));
        if !cancelled {
            // The number may belong to another file by now.
            let _ = self.fd.take().map(IntoRawFd::into_raw_fd);
        }
        result.map(drop)
    }
}

// SAFETY: the entry points to no memory, and the value owns the file it names.
unsafe impl Operation for Close {
    type Output = io::Result<()>;
    const CANCEL_ON_DROP: bool = false;

    fn entry(&mut self) -> Entry {
        let fd = self.fd.as_ref().map_or(-1, AsRawFd::as_raw_fd);
        opcode::Close::new(types::Fd(fd)).build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<()> {
        self.finish(result)
    }

    /// The kernel never saw it: close it here.
    fn rejected(self, _error: io::Error) -> io::Result<()> {
        drop(self.fd);
        Ok(())
    }

    fn discard(self, result: io::Result<u32>, _flags: u32) {
        let _ = self.finish(result);
    }
}

/// Take over the file descriptor that is the result of an operation.
///
/// # Safety
/// `fd` must be such a result, not taken over before.
#[cfg(any(feature = "fs", feature = "net"))]
pub(crate) unsafe fn opened(fd: u32) -> SharedFd {
    // SAFETY: the kernel just made this descriptor and nobody else has it (the caller's promise). It fits in an `i32`: a
    // result is one.
    SharedFd::new(unsafe { OwnedFd::from_raw_fd(fd as RawFd) })
}
