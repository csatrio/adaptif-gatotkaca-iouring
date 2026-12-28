//! TCP.

use std::{
    io,
    net::{Shutdown, SocketAddr, ToSocketAddrs},
    os::linux::net::TcpStreamExt,
    time::Duration,
};

use gk_ring_contracts::{
    buf::{BufResult, IoBuf, IoBufMut},
    errors::RingError,
};
use gk_ring_core::{
    net::{self, Address},
    ring::Handle,
};

use super::{
    Deadline, Modes, Socket,
    accept::{Listening, Next},
    as_std, limited, no_address, open, plain, socket, stream, within,
};

/// A TCP connection: [`std::net::TcpStream`] on a ring.
///
/// A task can read while another writes, each with a handle of its own ([`Clone`]).
pub struct TcpStream(Socket<std::net::TcpStream>);

socket!(TcpStream, std::net::TcpStream, SocketAddr);
plain!(TcpStream, std::net::TcpStream);
limited!(TcpStream, std::net::TcpStream, SocketAddr);
stream!(TcpStream);

impl TcpStream {
    /// Connect to the first of the addresses that takes the connection, as in the standard library. The error is that of the last one;
    /// without an address it is `InvalidInput`.
    pub async fn connect(ring: &Handle, address: impl ToSocketAddrs) -> io::Result<Self> {
        let mut failed = no_address();
        for address in address.to_socket_addrs()? {
            match Self::connect_to(ring, address).await {
                Ok(stream) => return Ok(stream),
                Err(error) => failed = error,
            }
        }
        Err(failed)
    }

    async fn connect_to(ring: &Handle, address: SocketAddr) -> io::Result<Self> {
        let stream = Self::unconnected(ring, &address)?;
        loop {
            match net::connect(ring, &stream.0, address).await {
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) if error.raw_os_error() != Some(libc::EISCONN) => return Err(error),
                _ => return Ok(stream),
            }
        }
    }

    /// Connect within `limit`, or end with `TimedOut`, as in the standard library. A limit of zero is `InvalidInput`.
    pub async fn connect_timeout(ring: &Handle, address: &SocketAddr, limit: Duration) -> io::Result<Self> {
        let stream = Self::unconnected(ring, address)?;
        if limit.is_zero() {
            // The same error as there: an option of the socket refuses it too, before it asks the kernel.
            stream.0.0.std.set_read_timeout(Some(limit))?;
        }
        let (result, stopped) =
            within(ring, Deadline::after(limit), RingError::TimedOut, |ring| net::connect(ring, &stream.0, *address)).await;
        stopped.tell(result).map(|()| stream)
    }

    fn unconnected(ring: &Handle, address: &SocketAddr) -> io::Result<Self> {
        let family = if address.is_ipv4() { libc::AF_INET } else { libc::AF_INET6 };
        Ok(Self(Socket::new(ring, open(family, libc::SOCK_STREAM)?.into())))
    }

    /// As [`read`](Self::read), but what came stays for the next read.
    pub async fn peek<B: IoBufMut<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
        self.0.recv(buf, libc::MSG_PEEK).await
    }

    as_std! { std::net::TcpStream:
        shutdown(how: Shutdown) -> ();
        set_nodelay(nodelay: bool) -> ();
        nodelay() -> bool;
        set_ttl(ttl: u32) -> ();
        ttl() -> u32;
    }

    /// The method [`set_quickack`](TcpStreamExt::set_quickack) of the standard library.
    pub fn set_quickack(&self, quickack: bool) -> io::Result<()> {
        self.0.0.std.set_quickack(quickack)
    }

    /// The method [`quickack`](TcpStreamExt::quickack) of the standard library.
    pub fn quickack(&self) -> io::Result<bool> {
        self.0.0.std.quickack()
    }
}

/// A TCP socket that waits for connections: [`std::net::TcpListener`] on a ring.
///
/// With the setting [`accept_multishot`](gk_ring_contracts::builder::GkRingBuilder#structfield.accept_multishot) one entry of the ring accepts
/// all of them: see the [module](super#one-entry-for-all-connections).
pub struct TcpListener(Socket<Listening>);

socket!(TcpListener, std::net::TcpListener, SocketAddr);

impl TcpListener {
    /// Listen on the first of the addresses that can be bound, as in the standard library: with `SO_REUSEADDR`, and with port 0 for any
    /// free port.
    pub fn bind(ring: &Handle, address: impl ToSocketAddrs) -> io::Result<Self> {
        Ok(Self(Socket::new(ring, Listening::new(ring, std::net::TcpListener::bind(address)?))))
    }

    /// Take over a socket of the standard library.
    pub fn from_std(ring: &Handle, socket: std::net::TcpListener) -> io::Result<Self> {
        Socket::adopt(ring, Listening::new(ring, socket)).map(Self)
    }

    /// The socket of the standard library, or this handle again if it is not the only one: another holder, or an operation in flight, still
    /// needs it.
    ///
    /// With `accept_multishot` it also comes back while that entry runs, which this stops, and while connections wait that it accepted. So drive
    /// the ring, take those with [`accept`](Self::accept) in non-blocking mode, and try again.
    pub fn into_std(self) -> Result<std::net::TcpListener, Self> {
        if self.0.is_only_one() && !self.0.0.std.stop() {
            return Err(self);
        }
        self.0.into_std().map(Listening::into_std).map_err(Self)
    }

    /// Another file descriptor for the same socket, as in the standard library. They share its time limits and modes, and what
    /// `accept_multishot` accepted. For another handle [`Clone`] is enough, and costs no system call.
    pub fn try_clone(&self) -> io::Result<Self> {
        let shared = &self.0.0;
        Ok(Self(Socket::with(&shared.ring, shared.std.try_clone()?, shared.modes.clone())))
    }

    /// Wait for a connection, and return it with the address of the peer.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let end = self.0.accept_end();
        loop {
            let (stream, peer) = self.next(end).await?;
            let peer = match peer {
                Peer::Known(peer) => peer,
                Peer::Unasked => match stream.peer_addr() {
                    Ok(peer) => peer,
                    // It is gone already, and nothing can be done with the connection.
                    Err(error) if error.kind() == io::ErrorKind::NotConnected => continue,
                    Err(error) => return Err(error),
                },
            };
            return Ok((self.connection(stream), peer));
        }
    }

    async fn next(&self, end: Deadline) -> io::Result<(std::net::TcpStream, Peer)> {
        let std = &self.0.0.std;
        if self.0.non_blocking() {
            if let Some(stream) = std.waiting() {
                return Ok((stream.into(), Peer::Unasked));
            }
            // The kernel would wait all the same. This cannot.
            return std.accept().map(|(stream, peer)| (stream, Peer::Known(peer)));
        }
        let _ordinary = if self.0.0.ring.settings().accept_multishot {
            match std.next(end).await? {
                Next::Connection(stream) => return Ok((stream.into(), Peer::Unasked)),
                Next::Ordinary(ordinary) => Some(ordinary),
            }
        } else {
            None
        };
        match self.0.accept(end).await? {
            (stream, Address::Ip(peer)) => Ok((stream, Peer::Known(peer))),
            _ => Err(RingError::InvalidArgument.into()),
        }
    }

    /// It has the time limits of the listener, as Linux hands them on for TCP.
    fn connection(&self, stream: std::net::TcpStream) -> TcpStream {
        let (ring, modes) = (&self.0.0.ring, &self.0.0.modes);
        TcpStream(Socket::with(ring, stream, Modes::limited(modes.read_limit.get(), modes.write_limit.get())))
    }

    /// The connections that come, one after the other and without an end.
    pub fn incoming(&self) -> TcpIncoming<'_> {
        TcpIncoming { listener: self }
    }

    as_std! { std::net::TcpListener:
        set_ttl(ttl: u32) -> ();
        ttl() -> u32;
    }
}

/// Who a connection is from.
enum Peer {
    Known(SocketAddr),
    /// A multishot accept does not tell.
    Unasked,
}

/// The connections of a [`TcpListener`]: see [`incoming`](TcpListener::incoming).
#[derive(Debug)]
pub struct TcpIncoming<'a> {
    listener: &'a TcpListener,
}

impl TcpIncoming<'_> {
    /// The next connection. Never `None`, as in the standard library; after an error the next call tries again.
    pub async fn next(&mut self) -> Option<io::Result<TcpStream>> {
        let listener = self.listener;
        Some(listener.next(listener.0.accept_end()).await.map(|(stream, _)| listener.connection(stream)))
    }
}
