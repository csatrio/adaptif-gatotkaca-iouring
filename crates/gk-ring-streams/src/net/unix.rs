//! Unix sockets.

use std::{
    io,
    net::Shutdown,
    os::unix::net::{self as std_net, SocketAddr},
    path::Path,
};

use gk_ring_contracts::{
    buf::{BufResult, IoBuf, IoBufMut},
    errors::RingError,
};
use gk_ring_core::{
    net::{self, Address},
    ring::Handle,
};

use super::{Socket, as_std, limited, open, plain, socket, stream};

/// The address as the standard library has it: a peer without a name has an address too.
fn unix(address: Address) -> io::Result<SocketAddr> {
    match address {
        Address::Unix(address) => Ok(address),
        Address::Other(0) => SocketAddr::from_pathname(""),
        _ => Err(RingError::InvalidArgument.into()),
    }
}

/// A connection over a Unix socket: [`std::os::unix::net::UnixStream`] on a ring.
///
/// A task can read while another writes, each with a handle of its own ([`Clone`]).
pub struct UnixStream(Socket<std_net::UnixStream>);

socket!(UnixStream, std::os::unix::net::UnixStream, SocketAddr);
plain!(UnixStream, std::os::unix::net::UnixStream);
limited!(UnixStream, std::os::unix::net::UnixStream, SocketAddr);
stream!(UnixStream);

impl UnixStream {
    /// Connect to the socket at `path`. It waits if the listener has as many connections waiting as it takes.
    pub async fn connect(ring: &Handle, path: impl AsRef<Path>) -> io::Result<Self> {
        Self::connect_addr(ring, &SocketAddr::from_pathname(path)?).await
    }

    /// Connect to `address`, such as an abstract one.
    pub async fn connect_addr(ring: &Handle, address: &SocketAddr) -> io::Result<Self> {
        let stream = Self(Socket::new(ring, open(libc::AF_UNIX, libc::SOCK_STREAM)?.into()));
        net::connect(ring, &stream.0, address.clone()).await?;
        Ok(stream)
    }

    /// Two sockets that are connected to each other, without a name.
    pub fn pair(ring: &Handle) -> io::Result<(Self, Self)> {
        let (one, other) = std_net::UnixStream::pair()?;
        Ok((Self(Socket::new(ring, one)), Self(Socket::new(ring, other))))
    }

    as_std! { std::os::unix::net::UnixStream: shutdown(how: Shutdown) -> (); }
}

/// A Unix socket that waits for connections: [`std::os::unix::net::UnixListener`] on a ring.
pub struct UnixListener(Socket<std_net::UnixListener>);

socket!(UnixListener, std::os::unix::net::UnixListener, SocketAddr);
plain!(UnixListener, std::os::unix::net::UnixListener);

impl UnixListener {
    /// Listen at `path`, where the socket is created. If something is there, it is the error `AddrInUse`, and nobody removes the path
    /// afterwards, both as in the standard library.
    pub fn bind(ring: &Handle, path: impl AsRef<Path>) -> io::Result<Self> {
        Ok(Self(Socket::new(ring, std_net::UnixListener::bind(path)?)))
    }

    /// Listen at `address`, such as an abstract one.
    pub fn bind_addr(ring: &Handle, address: &SocketAddr) -> io::Result<Self> {
        Ok(Self(Socket::new(ring, std_net::UnixListener::bind_addr(address)?)))
    }

    /// Wait for a connection, and return it with the address of the peer, which mostly has no name.
    pub async fn accept(&self) -> io::Result<(UnixStream, SocketAddr)> {
        if self.0.non_blocking() {
            // The kernel would wait all the same. This cannot.
            let (stream, peer) = self.0.0.std.accept()?;
            return Ok((UnixStream(Socket::new(&self.0.0.ring, stream)), peer));
        }
        let (stream, peer) = self.0.accept(self.0.accept_end()).await?;
        Ok((UnixStream(Socket::new(&self.0.0.ring, stream)), unix(peer)?))
    }

    /// The connections that come, one after the other and without an end.
    pub fn incoming(&self) -> UnixIncoming<'_> {
        UnixIncoming { listener: self }
    }
}

/// The connections of a [`UnixListener`]: see [`incoming`](UnixListener::incoming).
#[derive(Debug)]
pub struct UnixIncoming<'a> {
    listener: &'a UnixListener,
}

impl UnixIncoming<'_> {
    /// The next connection. Never `None`, as in the standard library; after an error the next call tries again.
    pub async fn next(&mut self) -> Option<io::Result<UnixStream>> {
        Some(self.listener.accept().await.map(|(stream, _)| stream))
    }
}

/// A Unix socket for messages: [`std::os::unix::net::UnixDatagram`] on a ring.
///
/// Unlike UDP none is lost on the way, and none comes before an earlier one: a send waits while the peer has no room. A message that is
/// longer than the room of the buffer is cut.
pub struct UnixDatagram(Socket<std_net::UnixDatagram>);

socket!(UnixDatagram, std::os::unix::net::UnixDatagram, SocketAddr);
plain!(UnixDatagram, std::os::unix::net::UnixDatagram);
limited!(UnixDatagram, std::os::unix::net::UnixDatagram, SocketAddr);

impl UnixDatagram {
    /// A socket at `path`, where it is created.
    pub fn bind(ring: &Handle, path: impl AsRef<Path>) -> io::Result<Self> {
        Ok(Self(Socket::new(ring, std_net::UnixDatagram::bind(path)?)))
    }

    /// A socket at `address`, such as an abstract one.
    pub fn bind_addr(ring: &Handle, address: &SocketAddr) -> io::Result<Self> {
        Ok(Self(Socket::new(ring, std_net::UnixDatagram::bind_addr(address)?)))
    }

    /// A socket without a name, which nobody can send to.
    pub fn unbound(ring: &Handle) -> io::Result<Self> {
        Ok(Self(Socket::new(ring, std_net::UnixDatagram::unbound()?)))
    }

    /// Two sockets that are connected to each other, without a name.
    pub fn pair(ring: &Handle) -> io::Result<(Self, Self)> {
        let (one, other) = std_net::UnixDatagram::pair()?;
        Ok((Self(Socket::new(ring, one)), Self(Socket::new(ring, other))))
    }

    /// The method [`connect`](std::os::unix::net::UnixDatagram::connect) of the standard library: note the peer for
    /// [`send`](Self::send), and take messages from no other. It does not wait.
    pub fn connect(&self, path: impl AsRef<Path>) -> io::Result<()> {
        self.0.0.std.connect(path)
    }

    /// As [`connect`](Self::connect), to an address such as an abstract one.
    pub fn connect_addr(&self, address: &SocketAddr) -> io::Result<()> {
        self.0.0.std.connect_addr(address)
    }

    /// Receive a message, and the address it came from: one without a name if the sender has none.
    pub async fn recv_from<B: IoBufMut<By>, By: 'static>(&self, buf: B) -> BufResult<(usize, SocketAddr), B> {
        let (result, buf) = self.0.recv_from(buf, 0).await;
        (result.and_then(|(n, address)| Ok((n, unix(address)?))), buf)
    }

    /// Receive a message.
    pub async fn recv<B: IoBufMut<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
        self.0.recv(buf, 0).await
    }

    /// Send the bytes of `buf` as one message to the socket at `path`.
    pub async fn send_to<B: IoBuf<By>, By: 'static>(&self, buf: B, path: impl AsRef<Path>) -> BufResult<usize, B> {
        match SocketAddr::from_pathname(path) {
            Ok(address) => self.0.send_to(buf, &address.into()).await,
            Err(error) => (Err(error), buf),
        }
    }

    /// Send the bytes of `buf` as one message to `address`, such as an abstract one.
    pub async fn send_to_addr<B: IoBuf<By>, By: 'static>(&self, buf: B, address: &SocketAddr) -> BufResult<usize, B> {
        self.0.send_to(buf, &address.clone().into()).await
    }

    /// Send the bytes of `buf` as one message to the peer of [`connect`](Self::connect).
    pub async fn send<B: IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
        self.0.send_one(buf).await
    }

    as_std! { std::os::unix::net::UnixDatagram: shutdown(how: Shutdown) -> (); }
}
