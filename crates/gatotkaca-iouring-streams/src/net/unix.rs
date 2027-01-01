//! Unix sockets.

use std::{
    io,
    net::Shutdown,
    os::unix::net::{self as std_net, SocketAddr},
    path::Path,
};

use gatotkaca_iouring_contracts::{
    buf::{BufResult, IoBuf, IoBufMut},
    errors::RingError,
    socket::SocketOptions,
};
use gatotkaca_iouring_core::{net::Address, ring::Handle};

use super::{
    MessageSocket, Socket,
    accept::{Listener, Listening, Peer},
    as_std, fed, limited,
    make::{self, open},
    plain, socket, stream,
};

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
    /// Connect to the socket at `path`. It waits if the listener has as many connections waiting as it takes. The
    /// `options` are set before. With a [`send_timeout`](SocketOptions::send_timeout) among them it waits no longer than that, and ends with
    /// `WouldBlock` then.
    pub async fn connect(ring: &Handle, path: impl AsRef<Path>, options: &SocketOptions) -> io::Result<Self> {
        Self::connect_addr(ring, &SocketAddr::from_pathname(path)?, options).await
    }

    /// Connect to `address`, such as an abstract one.
    pub async fn connect_addr(ring: &Handle, address: &SocketAddr, options: &SocketOptions) -> io::Result<Self> {
        let stream = Self(Socket::made(ring, open(libc::AF_UNIX, libc::SOCK_STREAM, options)?.into(), options)?);
        stream.0.connect(stream.0.write_end(), address.clone()).await?;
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
///
/// With the setting [`accept_multishot`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.accept_multishot) one entry of the ring accepts
/// all of them: see the [module](super#one-entry-for-all-connections).
pub struct UnixListener(Socket<Listening<std_net::UnixListener>>);

socket!(UnixListener, std::os::unix::net::UnixListener, SocketAddr);
fed!(UnixListener, std::os::unix::net::UnixListener, "accept_multishot", "connections", "accept");

impl UnixListener {
    /// Listen at `path`, where the socket is created. If something is there, it is the error `AddrInUse`, and nobody removes the path
    /// afterwards, both as in the standard library. The `options` are set before.
    pub fn bind(ring: &Handle, path: impl AsRef<Path>, options: &SocketOptions) -> io::Result<Self> {
        Self::bind_addr(ring, &SocketAddr::from_pathname(path)?, options)
    }

    /// Listen at `address`, such as an abstract one.
    pub fn bind_addr(ring: &Handle, address: &SocketAddr, options: &SocketOptions) -> io::Result<Self> {
        Socket::made(ring, Listening::new(ring, make::unix_listener(address, options)?.into()), options).map(Self)
    }

    /// Wait for a connection, and return it with the address of the peer, which mostly has no name.
    pub async fn accept(&self) -> io::Result<(UnixStream, SocketAddr)> {
        let (stream, peer) = self.0.next(self.0.read_end()).await?;
        let peer = match peer {
            Peer::Known(peer) => peer,
            // Also of one that is gone already: unlike with TCP it keeps its address.
            Peer::Unasked => stream.peer_addr()?,
        };
        Ok((UnixStream(Socket::new(&self.0.0.ring, stream)), peer))
    }

    /// The connections that come, one after the other and without an end.
    pub fn incoming(&self) -> UnixIncoming<'_> {
        UnixIncoming { listener: self }
    }
}

impl Listener for std_net::UnixListener {
    type Stream = std_net::UnixStream;
    type Peer = SocketAddr;

    fn accept_std(&self) -> io::Result<(Self::Stream, SocketAddr)> {
        self.accept()
    }

    fn peer(address: Address) -> io::Result<SocketAddr> {
        unix(address)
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
        let listener = &self.listener.0;
        let stream = listener.next(listener.read_end()).await;
        Some(stream.map(|(stream, _)| UnixStream(Socket::new(&listener.0.ring, stream))))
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
    /// A socket at `path`, where it is created. The `options` are set before.
    pub fn bind(ring: &Handle, path: impl AsRef<Path>, options: &SocketOptions) -> io::Result<Self> {
        Self::bind_addr(ring, &SocketAddr::from_pathname(path)?, options)
    }

    /// A socket at `address`, such as an abstract one.
    pub fn bind_addr(ring: &Handle, address: &SocketAddr, options: &SocketOptions) -> io::Result<Self> {
        Socket::made(ring, make::unix_datagram(address, options)?.into(), options).map(Self)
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
        let (result, buf) = self.0.recv_from_until(self.0.read_end(), buf, 0).await;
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

impl MessageSocket for UnixDatagram {
    type Address = SocketAddr;

    fn address(from: Address) -> io::Result<SocketAddr> {
        unix(from)
    }
}
