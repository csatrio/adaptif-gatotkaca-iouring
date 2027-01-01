//! Entries for a file of either kind, and the counted file descriptor.

#[cfg(any(feature = "fs", feature = "net"))]
use std::os::fd::FromRawFd;
use std::{
    io,
    os::fd::{AsFd, AsRawFd, BorrowedFd, IntoRawFd, OwnedFd, RawFd},
    rc::Rc,
};

use gatotkaca_iouring_contracts::{
    builder::IoPoll,
    errors::RingError,
    target::{AsTarget, Target},
};
use io_uring::{opcode, squeue::Entry, types};

use super::{Handle, Op, Operation};

/// Build an entry for a [`Target`]: `with_target!(file.target(), |fd| opcode::Read::new(fd, ptr, len).build())`.
///
/// `fd` is an `io_uring::types::Fd` or an `io_uring::types::Fixed`, which an opcode takes both. The crate that uses it depends on
/// `io-uring` and `gatotkaca-iouring-contracts`, as every crate with an operation of its own does.
#[macro_export]
macro_rules! with_target {
    ($target:expr, |$fd:ident| $entry:expr) => {
        match $target {
            ::gatotkaca_iouring_contracts::target::Target::Fd(raw) => {
                let $fd = ::io_uring::types::Fd(raw);
                $entry
            }
            ::gatotkaca_iouring_contracts::target::Target::Fixed(slot) => {
                let $fd = ::io_uring::types::Fixed(slot);
                $entry
            }
        }
    };
}

/// An open file with a count of its handles; each operation in flight on it holds one.
///
/// The file is closed with `close(2)` when the last handle is dropped. [`close`](Self::close) closes it through the ring
/// and tells of an error.
#[derive(Clone, Debug)]
pub struct SharedFd(Rc<OwnedFd>);

impl SharedFd {
    /// Take over an open file: a `File`, a `TcpStream`, an `OwnedFd`.
    pub fn new(fd: impl Into<OwnedFd>) -> Self {
        Self(Rc::new(fd.into()))
    }

    /// The file descriptor itself, or this handle again if it is not the only one.
    pub fn try_into_owned(self) -> Result<OwnedFd, Self> {
        // UNWRAP: does not panic. If this is the only handle, the descriptor moves out of it; else the handle comes back as
        // the error.
        Rc::try_unwrap(self.0).map_err(Self)
    }

    /// Close the file through the ring. This handle comes back if it is not the only one: another holder, or an operation
    /// in flight, still needs the file.
    ///
    /// The close happens also if the future is dropped. A ring with [`IoPoll`] can close nothing: there it is a
    /// `close(2)`, when the future is polled or dropped.
    pub fn close(self, ring: &Handle) -> Result<Op<Close>, Self> {
        self.try_into_owned().map(|fd| {
            let close = Close { fd };
            match ring.settings().io_poll {
                IoPoll::Off => ring.start(close),
                // Such a ring refuses every close with an error that looks like that of the file: `rejected` calls `close(2)`.
                IoPoll::Spin | IoPoll::Hybrid => ring.reject(close, RingError::InvalidArgument.into()),
            }
        })
    }
}

// SAFETY: the value holds the open file.
unsafe impl AsTarget for SharedFd {
    fn target(&self) -> Target {
        Target::Fd(self.0.as_raw_fd())
    }
}

impl AsFd for SharedFd {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }
}

impl AsRawFd for SharedFd {
    fn as_raw_fd(&self) -> RawFd {
        self.0.as_raw_fd()
    }
}

/// The operation of [`SharedFd::close`].
#[derive(Debug)]
pub struct Close {
    /// Ours until the kernel answered that it took the descriptor.
    fd: OwnedFd,
}

impl Close {
    /// The kernel looked at the close. A cancelled one did not happen; any other result means that the descriptor is gone,
    /// as with `close(2)`.
    fn finish(self, result: io::Result<u32>) -> io::Result<()> {
        let cancelled = matches!(&result, Err(error) if error.raw_os_error() == Some(libc::ECANCELED));
        if !cancelled {
            // Not to be closed again: the number may belong to another file by now.
            let _ = self.fd.into_raw_fd();
        }
        result.map(drop)
    }
}

// SAFETY: the entry points to no memory, and the value owns the file it names.
unsafe impl Operation for Close {
    type Output = io::Result<()>;
    const CANCEL_ON_DROP: bool = false;

    fn entry(&mut self) -> Entry {
        opcode::Close::new(types::Fd(self.fd.as_raw_fd())).build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<()> {
        self.finish(result)
    }

    /// The kernel never saw it: close it here. Dropping the descriptor would hide an error.
    fn rejected(self, _error: io::Error) -> io::Result<()> {
        // SAFETY: the descriptor was owned here, and is given up.
        if unsafe { libc::close(self.fd.into_raw_fd()) } == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
    }

    fn discard(self, result: io::Result<u32>, _flags: u32) {
        let _ = self.finish(result);
    }

    /// Whether the kernel closed it is not known. It is not closed again: the number may belong to another file by now.
    fn lost(self) -> Result<Self::Output, Self> {
        let _ = self.fd.into_raw_fd();
        Ok(Err(RingError::Closed.into()))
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
