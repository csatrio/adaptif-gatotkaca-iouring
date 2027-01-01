//! The sockets of the standard library, on the ring: the same names, methods, results and errors.
//!
//! | Here | In the standard library |
//! |---|---|
//! | [`TcpListener`], [`TcpStream`], [`UdpSocket`] | [`std::net`] |
//! | [`UnixListener`], [`UnixStream`], [`UnixDatagram`] | [`std::os::unix::net`] |
//!
//! What can wait is `async` here and goes through the ring. What cannot, such as `local_addr`, `shutdown` or an option, is the
//! method of the standard library itself, called at once, and `bind` takes the same steps as there. So is `connect` of a socket for messages, which only notes the address.
//!
//! ```
//! # #[path = "../../../gatotkaca-iouring-core/tests/common/mod.rs"] mod common;
//! use gatotkaca_iouring_contracts::socket::SocketOptions;
//! use gatotkaca_iouring_core::ring::Handle;
//! use gatotkaca_iouring_streams::net::{TcpListener, TcpStream};
//!
//! async fn hello(ring: &Handle) -> std::io::Result<Vec<u8>> {
//!     let listener = TcpListener::bind(ring, "127.0.0.1:0", &SocketOptions::new())?;
//!     let client = TcpStream::connect(ring, listener.local_addr()?, &SocketOptions::new().tcp_nodelay(true)).await?;
//!     let (server, _address) = listener.accept().await?;
//!     client.write_all("hello").await.0?;
//!     let (count, buf) = server.read(Vec::with_capacity(4096)).await;
//!     assert_eq!(count?, buf.len());
//!     Ok(buf)
//! }
//! # let ring = gatotkaca_iouring_scheduler::Scheduler::new(8)?;
//! # assert_eq!(common::block_on(&ring, hello(&ring))?, b"hello");
//! # Ok::<(), std::io::Error>(())
//! ```
//!
//! # What is different
//!
//! - What makes a socket takes the ring as its first argument, and it belongs to the thread of that ring.
//! - `bind` and `connect` take [`SocketOptions`](gatotkaca_iouring_contracts::socket::SocketOptions) as their last argument, and set them before the socket is bound or connected: `reuse_port` needs that, for
//!   example. If one is refused, that is the error, and with several addresses the next one is tried. `SocketOptions::new()` changes nothing. What is
//!   made without an address (`pair`, `unbound`), and `connect` of a socket for messages, takes none: use [`SocketOptions::apply`](gatotkaca_iouring_contracts::socket::SocketOptions::apply) there.
//! - A buffer is handed over and comes back with the result, also after an error. What is received takes the place of what was in it, up to
//!   its whole room: hand in [`into_spare`](gatotkaca_iouring_contracts::buf::IoBufMut::into_spare) to append, or
//!   [`into_slice_mut(..n)`](gatotkaca_iouring_contracts::buf::IoBufMut::into_slice_mut) for a limit.
//! - [`Clone`] gives another handle of the same socket, for another task. `try_clone` duplicates the file descriptor, as in the standard
//!   library.
//! - The socket is closed when its last handle is gone, and what is in flight on it holds one: after a future was dropped, that is when the
//!   ring is next driven.
//! - A future that is dropped before it ended is cancelled. What it had received or accepted by then is lost, and nobody knows how much of
//!   a write was sent. For a limit of time use `set_read_timeout` and `set_write_timeout`, which lose nothing.
//! - A limit of time is one of the timers of the ring, which needs no slot. So it also ends an operation that waits for one, as every slot is
//!   held by others. It is over up to a tick later, the setting `timer_tick`, and never earlier.
//! - A read of zero bytes on a TCP stream that finds nothing before the time limit is over ends with `WouldBlock`, not with 0.
//! - An address given as a name is looked up as there, and that blocks the thread of the ring. Look names up elsewhere.
//! - A time limit and the non-blocking mode are noted here when they are set, as the kernel does not look at them for io_uring. So set them
//!   with the methods of these types or the options of `bind` and `connect`, not through the file descriptor.
//!
//! # As a stream of chunks
//!
//! [`Pool::recv`](crate::Pool::recv) takes each of these sockets, and then receives into buffers it shares, with one entry for all that comes:
//! the way for many connections. [`Pool::recv_from`](crate::Pool::recv_from) does the same for the messages of a [`UdpSocket`] or a
//! [`UnixDatagram`] and tells who sent each: the way for a server. The receives of the sockets themselves take one entry each, as the buffer
//! comes with the call. A pool does not look at the time limit or the non-blocking mode.
//!
//! # One entry for all connections
//!
//! With the setting [`accept_multishot`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.accept_multishot) a [`TcpListener`] or
//! [`UnixListener`] accepts with one entry of the ring for all its connections. Its methods are the same. What is different:
//!
//! - It begins with the first `accept` and goes on by itself: up to
//!   [`accept_ahead`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.accept_ahead) connections wait here for a task that takes them. So
//!   take them all with this listener. One that shares its port with other threads or processes keeps what it has accepted from them.
//! - Nothing is lost by dropping a future of `accept`, or by its time limit: the connection waits for the next one. Those that nobody took are
//!   closed with the listener.
//! - The kernel does not tell the address of the peer, so [`accept`](TcpListener::accept) asks for it with a system call, which
//!   [`incoming`](TcpListener::incoming) spares. A TCP connection that its peer has already reset has none any more, and is passed over.
//!
//! # One entry for all messages
//!
//! With the setting [`udp_recv_from_multishot`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.udp_recv_from_multishot) a [`UdpSocket`]
//! receives with one entry of the ring for all its messages. Its methods are the same. What is different:
//!
//! - It begins with the first receive or peek and goes on by itself: up to
//!   [`udp_recv_from_ahead`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.udp_recv_from_ahead) messages wait here. Nothing is lost by
//!   dropping a future of a receive, or by its time limit. What nobody took is lost with the socket.
//! - A message is copied to the buffer of the caller, and only that one can be too small for it.
//! - All receives and peeks of the socket, and of its clones, find what waits here. A [`Pool`](crate::Pool) or another process does not: so do
//!   not receive from one socket in both ways.
//! - An error of a connected socket is told by the next receive that finds no message here, or by `take_error`, never by a send.
//! - The entry keeps the socket open until the ring is next driven after the last handle is gone.
//! - The sockets of a ring share a group of buffers, with the highest number that is free: 65535, if no [`Pool`](crate::Pool) has it.
//! - In non-blocking mode a message can come before an earlier one, if the ring runs with another
//!   [`TaskRun`](gatotkaca_iouring_contracts::builder::TaskRun) than `Deferred`.
//! - Without a free slot or buffer, while other operations wait for a slot, and always with `SqPoll`, a receive is an ordinary one, and so is one in non-blocking mode that finds nothing here.
//!   One that is dropped can then lose what it just received, as without the setting. It is the same with an `accept` that finds no free slot.
//!
//! # When the ring has no slot left
//!
//! Each of these entries takes a slot of the ring, also while no task accepts or receives. If an operation waits for a slot then, the entry is
//! stopped, and the next call starts it again: the setting
//! [`stop_idle_multishot`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.stop_idle_multishot), on by default. What it brought waits here as
//! before, and the rest in the kernel. While a task waits for it, it is left alone.

mod accept;
mod errors;
mod feed;
mod macros;
mod make;
mod message;
mod socket;
mod stop;
mod tcp;
mod udp;
mod unix;

#[cfg(test)]
mod tests;

pub(crate) use self::errors::is_stopped;
pub use self::{
    message::MessageSocket,
    tcp::{TcpIncoming, TcpListener, TcpStream},
    udp::UdpSocket,
    unix::{UnixDatagram, UnixIncoming, UnixListener, UnixStream},
};

use self::errors::no_address;
use self::macros::{as_std, fed, limited, plain, socket, stream};
use self::message::ip;
use self::socket::{Modes, Socket, limit};
use self::stop::within;
