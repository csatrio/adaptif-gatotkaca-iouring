//! Sockets for messages, and the address of a peer over IP.

use std::{io, net::SocketAddr};

use gatotkaca_iouring_contracts::{errors::RingError, target::AsTarget};
use gatotkaca_iouring_core::net::Address;

/// The address of a peer over IP.
pub(super) fn ip(address: Address) -> io::Result<SocketAddr> {
    match address {
        Address::Ip(address) => Ok(address),
        _ => Err(RingError::InvalidArgument.into()),
    }
}

/// A socket for messages, each from an address of its own: [`UdpSocket`](super::UdpSocket) and [`UnixDatagram`](super::UnixDatagram). For [`Pool::recv_from`](crate::Pool::recv_from).
pub trait MessageSocket: AsTarget + Clone {
    /// Where a message comes from, as the methods of the socket tell it.
    type Address;

    /// The address that the kernel told. An error if it is none of this kind of socket.
    fn address(from: Address) -> io::Result<Self::Address>;
}
