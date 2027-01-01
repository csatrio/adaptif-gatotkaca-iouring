//! Errors of the standard library and stopped operations.

use std::{io, net::SocketAddr};

use gatotkaca_iouring_contracts::errors::RingError;

// Errors of the standard library with a text of their own, which only it can make without the heap: so taken from there. The other arm of
// each is never reached.

/// For no address at all.
pub(super) fn no_address() -> io::Error {
    match std::net::TcpStream::connect(&[][..] as &[SocketAddr]) {
        Err(error) => error,
        Ok(_) => RingError::InvalidArgument.into(),
    }
}

/// For a `read_exact` when the stream has ended.
pub(super) fn ended() -> io::Error {
    match io::Read::read_exact(&mut io::empty(), &mut [0]) {
        Err(error) => error,
        Ok(()) => RingError::InvalidArgument.into(),
    }
}

/// For a `write_all` when nothing is taken.
pub(super) fn nothing_taken() -> io::Error {
    match io::Write::write_all(&mut (&mut [][..]), &[0]) {
        Err(error) => error,
        Ok(()) => RingError::InvalidArgument.into(),
    }
}

/// Whether an operation was cancelled, or ended by a signal.
pub(crate) fn is_stopped(error: &io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::ECANCELED | libc::EINTR))
}
