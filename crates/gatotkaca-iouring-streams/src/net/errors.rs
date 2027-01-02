//! Errors of the standard library and stopped operations.

use std::{io, net::SocketAddr};

use gatotkaca_iouring_contracts::errors::RingError;

/// For no address at all. An error of the standard library with a text of its own, which only it can make without the heap: so taken from there.
/// The other arm is never reached.
pub(super) fn no_address() -> io::Error {
    match std::net::TcpStream::connect(&[][..] as &[SocketAddr]) {
        Err(error) => error,
        Ok(_) => RingError::InvalidArgument.into(),
    }
}

/// Whether an operation was cancelled, or ended by a signal.
pub(crate) fn is_stopped(error: &io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::ECANCELED | libc::EINTR))
}
