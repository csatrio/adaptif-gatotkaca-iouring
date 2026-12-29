//! A listener whose connections all come from one multishot entry.

use std::{
    collections::VecDeque,
    io,
    os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd, RawFd},
};

use gk_ring_contracts::{builder::GkRingBuilder, completion::Completion, target::Target};
use gk_ring_core::{advanced::accept_multi, net::Address, ring::Handle};
use gk_ring_timers::Deadline;
use io_uring::squeue::Entry;

use super::{
    Socket,
    feed::{Came, Fed, Next, Source},
};

/// A listener of the standard library.
pub(super) trait Listener: AsFd + AsRawFd + From<OwnedFd> + 'static {
    /// The connection, and the address of its peer.
    type Stream: From<OwnedFd>;
    type Peer;

    /// The accept of the standard library.
    fn accept_std(&self) -> io::Result<(Self::Stream, Self::Peer)>;

    /// The address as the standard library has it.
    fn peer(address: Address) -> io::Result<Self::Peer>;
}

/// A listener of the standard library, and what a multishot accept brought for it.
pub(super) type Listening<L> = Fed<L, Connections>;

/// Who a connection is from.
pub(super) enum Peer<P> {
    Known(P),
    /// A multishot accept does not tell.
    Unasked,
}

#[derive(Default)]
pub(super) struct Connections;

// SAFETY: the entry points to nothing.
unsafe impl Source for Connections {
    type Item = OwnedFd;

    const KEEPS_ERRORS: bool = false;

    fn ahead(settings: &GkRingBuilder) -> u32 {
        settings.accept_ahead
    }

    fn entry(&self, ring: &Handle, file: Target) -> io::Result<Entry> {
        Ok(accept_multi(ring, file, 0))
    }

    fn came(&self, completion: &Completion) -> Came<OwnedFd> {
        match completion.result() {
            // SAFETY: the result of an accept is a new descriptor.
            Ok(fd) => Came::One(unsafe { OwnedFd::from_raw_fd(fd as RawFd) }),
            // Stopped by us or by the end of the ring, which the next start tells, or by a signal.
            Err(error) if [Some(libc::ECANCELED), Some(libc::EINTR)].contains(&error.raw_os_error()) => Came::Nothing,
            Err(error) => Came::Failed(error),
        }
    }
}

impl<L: Listener> Socket<Listening<L>> {
    /// The next connection, by the way that the settings and the mode of the socket want. Waits for it until `end`.
    pub(super) async fn next(&self, end: Deadline) -> io::Result<(L::Stream, Peer<L::Peer>)> {
        let listening = &self.0.std;
        if self.non_blocking() {
            if let Some(connection) = listening.waiting(VecDeque::pop_front) {
                return Ok((connection?.into(), Peer::Unasked));
            }
            // The kernel would wait all the same. This cannot.
            return listening.accept_std().map(|(stream, peer)| (stream, Peer::Known(peer)));
        }
        let _ordinary = if self.0.ring.settings().accept_multishot {
            match listening.next(end, VecDeque::pop_front).await? {
                Next::Came(connection) => return Ok((connection.into(), Peer::Unasked)),
                Next::Ordinary(ordinary) => Some(ordinary),
            }
        } else {
            None
        };
        let (stream, peer) = self.accept(end).await?;
        Ok((stream, Peer::Known(L::peer(peer)?)))
    }
}
