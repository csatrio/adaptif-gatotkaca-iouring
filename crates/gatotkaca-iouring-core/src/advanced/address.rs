//! Messages to a ring.

use std::{
    io,
    os::fd::{AsRawFd, BorrowedFd, OwnedFd},
};

use gatotkaca_iouring_contracts::errors::RingError;
use io_uring::{opcode, squeue::Entry, types::Fd};

use crate::ring::{Handle, Token};

/// The address of an inbox, for other threads. A message to it is a completion for the owner of the inbox, and wakes its ring if that
/// sleeps in the kernel.
///
/// After the inbox is closed, messages to it reach nothing. The address keeps the ring alive in the kernel, not its memory here: drop
/// the addresses of a ring that is closed.
#[derive(Debug)]
pub struct InboxAddress {
    /// A descriptor of its own: the number of the ring's could be another file by the time a message is sent.
    ring: OwnedFd,
    user_data: u64,
}

impl InboxAddress {
    /// The address of the inbox `token` of `ring`. Everything else that a token can name is refused with `InvalidInput`: a message
    /// would end it while the kernel still works on it.
    pub fn new(ring: &Handle, token: Token) -> io::Result<Self> {
        if !ring.is_inbox(token) {
            return Err(RingError::InvalidArgument.into());
        }
        // SAFETY: the ring has an open inbox, so it is not closed, and it stays open during the call.
        let fd = unsafe { BorrowedFd::borrow_raw(ring.as_raw_fd()) };
        Ok(Self { ring: fd.try_clone_to_owned()?, user_data: token.user_data() })
    }

    /// An entry for another ring that sends `res` to the inbox. Its own completion says whether that worked. The address has to live
    /// until then.
    pub fn message(&self, res: i32) -> Entry {
        opcode::MsgRingData::new(Fd(self.ring.as_raw_fd()), res, self.user_data, None).build()
    }

    /// Send `res` to the inbox now, from a thread that needs no ring of its own.
    #[cfg(kernel = "6.13")]
    pub fn post(&self, res: i32) -> io::Result<()> {
        /// `IORING_REGISTER_SEND_MSG_RING`, for which `io-uring` has no call. It takes no ring, but -1, and one entry.
        const SEND_MSG_RING: libc::c_uint = 31;
        let entry = self.message(res);
        // SAFETY: the kernel reads one entry during the call, and the descriptor in it is open that long.
        let sent = unsafe { libc::syscall(libc::SYS_io_uring_register, -1, SEND_MSG_RING, &raw const entry, 1) };
        if sent < 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
    }
}
