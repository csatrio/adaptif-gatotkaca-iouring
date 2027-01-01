//! The options of a socket, for TCP, UDP and Unix, with the standard library only.
//!
//! [`SocketOptions`] is a list of options that is set on any number of sockets. It has those of the crate `socket2` that Linux knows for these
//! sockets, and a few more. The standard library has methods for some of them and none for most, so this calls `setsockopt(2)` itself, from the
//! C library that the standard library is linked to anyway.
//!
//! ```
//! use std::{io, net::UdpSocket, time::Duration};
//! use gatotkaca_iouring_contracts::socket::SocketOptions;
//!
//! let options = SocketOptions::new().recv_buffer_size(256 * 1024).broadcast(true).ttl_v4(8);
//! let socket = UdpSocket::bind("127.0.0.1:0")?;
//! options.apply(&socket)?;
//! assert!(socket.broadcast()? && socket.ttl()? == 8);
//! # Ok::<(), io::Error>(())
//! ```
//!
//! An option of another kind of socket is refused by the kernel, and [`Refused`] says which one it was:
//!
//! ```
//! # use std::{io, os::unix::net::UnixDatagram};
//! # use gatotkaca_iouring_contracts::socket::SocketOptions;
//! # let socket = UnixDatagram::unbound()?;
//! let refused = SocketOptions::new().tcp_nodelay(true).apply(&socket).err();
//! assert_eq!(refused.map(|refused| refused.option()), Some("TCP_NODELAY"));
//! # Ok::<(), io::Error>(())
//! ```
//!
//! # When to set them
//!
//! All of them can be set on a socket that is neither bound nor connected yet. Some have to be: `reuse_address`, `reuse_port`, `only_v6`, `freebind_v4`,
//! `freebind_v6`, `ip_transparent_v4` and `ip_transparent_v6` matter while it is bound. The standard library makes and binds a socket in one step,
//! which is too late for these. `bind` and `connect` of `gatotkaca_iouring_streams::net` take the options, and set them in time.
//!
//! What a TCP listener has goes to the connections it accepts, but for a few options.
//!
//! # With a ring
//!
//! The kernel does not look at the limits of [`recv_timeout`](SocketOptions::recv_timeout) and [`send_timeout`](SocketOptions::send_timeout) for io_uring. The
//! sockets of `gatotkaca-iouring-streams` keep them themselves: they read them when they take a socket over (`from_std`), so set them before that, or with
//! the methods of these sockets. Those given to `bind` and `connect` there are kept as well.

mod general;
mod ip;
mod options;
mod sys;
mod tcp;
mod udp;
mod unix;
mod value;

pub use self::{
    general::Linger,
    options::{Refused, SocketOptions},
    udp::Interface,
};
