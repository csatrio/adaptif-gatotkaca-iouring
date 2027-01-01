//! Stopping an operation at its time limit, and waiting until a socket has room.

use std::{future::poll_fn, io, mem, os::fd::AsRawFd, pin::Pin, task::Poll};

use gatotkaca_iouring_contracts::{errors::RingError, target::AsTarget};
use gatotkaca_iouring_core::{
    ring::{Handle, Op, Operation},
    with_target,
};
use gatotkaca_iouring_scheduler::timers::{Deadline, sleep_until};
use io_uring::{opcode, squeue::Entry};

use super::errors::is_stopped;
use super::socket::Socket;

/// Whether an operation was stopped, and why.
pub(super) enum Stopped {
    No,
    Because(io::Error),
}

impl Stopped {
    /// The result of the operation. That it was stopped is no reason of its own.
    pub(super) fn tell<T>(self, result: io::Result<T>) -> io::Result<T> {
        match (self, result) {
            // A worker of the kernel that waited in it ends with `EINTR`.
            (Self::Because(why), Err(error)) if is_stopped(&error) => Err(why),
            (_, result) => result,
        }
    }
}

/// Run an operation, and stop it at `end`, because of `why`. It then still tells what it did: a receive can be done just before
/// it is stopped, and a send can have sent a part.
///
/// The timer is one of the ring's own, which takes no slot, and the limit counts from the call: so it also ends the wait for a slot. A linked
/// timeout of the kernel would be a chain, which cannot wait for one.
pub(super) async fn within<O: Operation>(
    ring: &Handle,
    end: Deadline,
    why: RingError,
    start: impl FnOnce(&Handle) -> Op<O>,
) -> (O::Output, Stopped) {
    if end == Deadline::Never {
        return (start(ring).await, Stopped::No);
    }
    let mut timer = std::pin::pin!(sleep_until(ring, end));
    let mut operation = start(ring);
    let mut stopped = Stopped::No;
    poll_fn(|cx| {
        loop {
            if let Poll::Ready(output) = Pin::new(&mut operation).poll(cx) {
                return Poll::Ready((output, mem::replace(&mut stopped, Stopped::No)));
            }
            if let Stopped::Because(_) = stopped {
                return Poll::Pending;
            }
            match timer.as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => stopped = Stopped::Because(error),
                Poll::Ready(Ok(())) => stopped = Stopped::Because(why.into()),
            }
            // And look again: one that waited for a slot is over now.
            operation.cancel();
        }
    })
    .await
}

/// Waits until a socket has room for what it sends. If it is connected, its peer has room too.
pub(super) struct Room<S>(pub(super) Socket<S>);

// SAFETY: the value holds the socket, and there is no pointer.
unsafe impl<S: AsRawFd + 'static> Operation for Room<S> {
    type Output = io::Result<()>;

    fn entry(&mut self) -> Entry {
        with_target!(self.0.target(), |fd| opcode::PollAdd::new(fd, libc::POLLOUT as u32).build())
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<()> {
        result.map(drop)
    }

    fn lost(self) -> Result<Self::Output, Self> {
        Ok(Err(RingError::Closed.into()))
    }
}
