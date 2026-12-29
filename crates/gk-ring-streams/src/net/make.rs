//! Making sockets. The standard library makes, binds and connects one in a single call, which leaves no room for options in between, so these are
//! its steps, one by one.

use std::{
    io,
    net::{SocketAddr, ToSocketAddrs},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
};

use gk_ring_contracts::socket::SocketOptions;
use gk_ring_core::net::Address;

use super::no_address;

/// How many connections wait for `accept`: what the standard library asks for with TCP.
const TCP_BACKLOG: i32 = 128;
/// The same with Unix: as many as the system allows.
const UNIX_BACKLOG: i32 = -1;

/// A new socket with `options`, closed on `exec` as those of the standard library.
pub(super) fn open(family: i32, kind: i32, options: &SocketOptions) -> io::Result<OwnedFd> {
    // SAFETY: a plain call.
    let fd = unsafe { libc::socket(family, kind | libc::SOCK_CLOEXEC, 0) };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: it was just made, and nobody else has it.
    let socket = unsafe { OwnedFd::from_raw_fd(fd) };
    options.apply(&socket)?;
    Ok(socket)
}

pub(super) fn family(address: &SocketAddr) -> i32 {
    if address.is_ipv4() { libc::AF_INET } else { libc::AF_INET6 }
}

fn bind(socket: &OwnedFd, address: impl Into<Address>) -> io::Result<()> {
    let bytes = address.into().to_bytes()?;
    // SAFETY: the kernel copies the bytes, which are there.
    told(unsafe { libc::bind(socket.as_raw_fd(), bytes.as_ptr().cast(), bytes.len() as libc::socklen_t) })
}

fn listen(socket: &OwnedFd, backlog: i32) -> io::Result<()> {
    // SAFETY: a plain call.
    told(unsafe { libc::listen(socket.as_raw_fd(), backlog) })
}

fn told(result: i32) -> io::Result<()> {
    if result < 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
}

/// What `make` returns for the first address it works for, or the error of the last one.
fn first<T>(addresses: impl ToSocketAddrs, make: impl Fn(SocketAddr) -> io::Result<T>) -> io::Result<T> {
    let mut failed = no_address();
    for address in addresses.to_socket_addrs()? {
        match make(address) {
            Ok(made) => return Ok(made),
            Err(error) => failed = error,
        }
    }
    Err(failed)
}

pub(super) fn tcp_listener(addresses: impl ToSocketAddrs, options: &SocketOptions) -> io::Result<OwnedFd> {
    first(addresses, |address| {
        // Before those of the caller, who can so turn it off.
        let socket = open(family(&address), libc::SOCK_STREAM, &SocketOptions::new().reuse_address(true))?;
        options.apply(&socket)?;
        bind(&socket, address)?;
        listen(&socket, TCP_BACKLOG)?;
        Ok(socket)
    })
}

pub(super) fn udp_socket(addresses: impl ToSocketAddrs, options: &SocketOptions) -> io::Result<OwnedFd> {
    first(addresses, |address| {
        let socket = open(family(&address), libc::SOCK_DGRAM, options)?;
        bind(&socket, address)?;
        Ok(socket)
    })
}

pub(super) fn unix_listener(address: &std::os::unix::net::SocketAddr, options: &SocketOptions) -> io::Result<OwnedFd> {
    let socket = open(libc::AF_UNIX, libc::SOCK_STREAM, options)?;
    bind(&socket, address.clone())?;
    listen(&socket, UNIX_BACKLOG)?;
    Ok(socket)
}

pub(super) fn unix_datagram(address: &std::os::unix::net::SocketAddr, options: &SocketOptions) -> io::Result<OwnedFd> {
    let socket = open(libc::AF_UNIX, libc::SOCK_DGRAM, options)?;
    bind(&socket, address.clone())?;
    Ok(socket)
}
