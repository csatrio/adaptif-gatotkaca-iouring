//! UDP.

use std::{
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs},
};

use gk_ring_contracts::buf::{BufResult, IoBuf, IoBufMut};
use gk_ring_core::{net::Address, ring::Handle};

use super::{MessageSocket, Socket, as_std, ip, limited, plain, socket};

/// A UDP socket: [`std::net::UdpSocket`] on a ring.
///
/// A message that is longer than the room of the buffer is cut, and the rest is lost.
pub struct UdpSocket(Socket<std::net::UdpSocket>);

socket!(UdpSocket, std::net::UdpSocket, SocketAddr);
plain!(UdpSocket, std::net::UdpSocket);
limited!(UdpSocket, std::net::UdpSocket, SocketAddr);

impl UdpSocket {
    /// Bind to the first of the addresses that can be bound, as in the standard library.
    pub fn bind(ring: &Handle, address: impl ToSocketAddrs) -> io::Result<Self> {
        Ok(Self(Socket::new(ring, std::net::UdpSocket::bind(address)?)))
    }

    /// The method [`connect`](std::net::UdpSocket::connect) of the standard library: note the peer for [`send`](Self::send) and
    /// [`recv`](Self::recv). It does not wait.
    pub fn connect(&self, address: impl ToSocketAddrs) -> io::Result<()> {
        self.0.0.std.connect(address)
    }

    /// Receive a message, and the address it came from.
    pub async fn recv_from<B: IoBufMut<By>, By: 'static>(&self, buf: B) -> BufResult<(usize, SocketAddr), B> {
        with_address(self.0.recv_from(buf, 0).await)
    }

    /// As [`recv_from`](Self::recv_from), but the message stays for the next receive.
    pub async fn peek_from<B: IoBufMut<By>, By: 'static>(&self, buf: B) -> BufResult<(usize, SocketAddr), B> {
        with_address(self.0.recv_from(buf, libc::MSG_PEEK).await)
    }

    /// Receive a message from the peer of [`connect`](Self::connect), or from anybody without one.
    pub async fn recv<B: IoBufMut<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
        self.0.recv(buf, 0).await
    }

    /// As [`recv`](Self::recv), but the message stays for the next receive.
    pub async fn peek<B: IoBufMut<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
        self.0.recv(buf, libc::MSG_PEEK).await
    }

    /// Send the bytes of `buf` as one message to the first of the addresses, as in the standard library. Without one it is
    /// `InvalidInput`.
    pub async fn send_to<B: IoBuf<By>, By: 'static>(&self, buf: B, address: impl ToSocketAddrs) -> BufResult<usize, B> {
        match address.to_socket_addrs().map(|mut addresses| addresses.next()) {
            Ok(Some(address)) => self.0.send_to(buf, &address.into()).await,
            // The error of the standard library, which has a text of its own. Nothing is sent.
            Ok(None) => (self.0.0.std.send_to(&[], &[][..] as &[SocketAddr]), buf),
            Err(error) => (Err(error), buf),
        }
    }

    /// Send the bytes of `buf` as one message to the peer of [`connect`](Self::connect).
    pub async fn send<B: IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
        self.0.send_one(buf).await
    }

    as_std! { std::net::UdpSocket:
        set_broadcast(broadcast: bool) -> ();
        broadcast() -> bool;
        set_multicast_loop_v4(on: bool) -> ();
        multicast_loop_v4() -> bool;
        set_multicast_ttl_v4(ttl: u32) -> ();
        multicast_ttl_v4() -> u32;
        set_multicast_loop_v6(on: bool) -> ();
        multicast_loop_v6() -> bool;
        join_multicast_v4(group: &Ipv4Addr, interface: &Ipv4Addr) -> ();
        join_multicast_v6(group: &Ipv6Addr, interface: u32) -> ();
        leave_multicast_v4(group: &Ipv4Addr, interface: &Ipv4Addr) -> ();
        leave_multicast_v6(group: &Ipv6Addr, interface: u32) -> ();
        set_ttl(ttl: u32) -> ();
        ttl() -> u32;
    }
}

impl MessageSocket for UdpSocket {
    type Address = SocketAddr;

    fn address(from: Address) -> io::Result<SocketAddr> {
        ip(from)
    }
}

fn with_address<B>((result, buf): BufResult<(usize, Address), B>) -> BufResult<(usize, SocketAddr), B> {
    (result.and_then(|(n, address)| Ok((n, ip(address)?))), buf)
}
