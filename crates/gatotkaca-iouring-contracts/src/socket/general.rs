//! Options of every socket.

use std::{ffi::OsStr, time::Duration};

use super::{
    options::options,
    sys::SOL_SOCKET,
    value::{flag, limit, micros, name, number, switched_seconds, unsigned},
};

/// What closing a connection does with bytes that the peer did not acknowledge yet: see [`SocketOptions::linger`](super::SocketOptions::linger).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Linger {
    /// Closing returns at once, and the kernel goes on sending. This is how a socket begins.
    Off,
    /// Closing waits until they are acknowledged, or for this long, in seconds, rounded up. That blocks the thread. With zero it does not wait: it throws
    /// them away and resets the connection.
    For(Duration),
}

options! {
    /// Bind to an address although connections from it are still winding down. The standard library sets it for a `TcpListener`.
    reuse_address(on: bool) => SOL_SOCKET, SO_REUSEADDR = 2, flag(on);
    /// Let several sockets bind to the same address, if each has this. The kernel spreads connections or messages over them, so each thread can have
    /// a socket of its own.
    reuse_port(on: bool) => SOL_SOCKET, SO_REUSEPORT = 15, flag(on);
    /// The size of the buffer for what comes, in bytes. The kernel takes twice as much for its own needs, and no more than `net.core.rmem_max` allows. For TCP it
    /// ends the automatic size, which is mostly better.
    recv_buffer_size(bytes: u32) => SOL_SOCKET, SO_RCVBUF = 8, number(bytes);
    /// The size of the buffer for what is sent, like [`recv_buffer_size`](Self::recv_buffer_size), with `net.core.wmem_max`.
    send_buffer_size(bytes: u32) => SOL_SOCKET, SO_SNDBUF = 7, number(bytes);
    /// How long a receive waits. `Duration::MAX` is no limit, and zero is refused, as in the standard library. Not used by io_uring: see the
    /// [module](super#with-a-ring).
    recv_timeout(time: Duration) => SOL_SOCKET, SO_RCVTIMEO_NEW = 66, limit(time);
    /// How long a send waits, like [`recv_timeout`](Self::recv_timeout), and a connect if it is set before.
    send_timeout(time: Duration) => SOL_SOCKET, SO_SNDTIMEO_NEW = 67, limit(time);
    /// What closing does with bytes that are still to be sent.
    linger(linger: Linger) => SOL_SOCKET, SO_LINGER = 13, match linger {
        Linger::Off => switched_seconds(false, Duration::ZERO),
        Linger::For(time) => switched_seconds(true, time),
    };
    /// Put urgent bytes of TCP among the others.
    out_of_band_inline(on: bool) => SOL_SOCKET, SO_OOBINLINE = 10, flag(on);
    /// The priority of what is sent, for the queues of the interface. More than 6 needs `CAP_NET_ADMIN`. [`tos_v4`](Self::tos_v4) changes it too: set that one
    /// first.
    priority(priority: u32) => SOL_SOCKET, SO_PRIORITY = 12, number(priority);
    /// The mark of what is sent, for routing and filters. Needs `CAP_NET_ADMIN` or `CAP_NET_RAW`.
    mark(mark: u32) => SOL_SOCKET, SO_MARK = 36, unsigned(mark);
    /// Use only the interface of this name, such as `eth0`. An empty name takes that back, which needs `CAP_NET_RAW`.
    bind_device(interface: impl AsRef<OsStr>) => SOL_SOCKET, SO_BINDTODEVICE = 25, name(interface.as_ref());
    /// The core whose connections and messages this socket gets, among those that share an address by [`reuse_port`](Self::reuse_port).
    cpu_affinity(cpu: u32) => SOL_SOCKET, SO_INCOMING_CPU = 49, number(cpu);
    /// How long a call that waits asks the device before it sleeps, in microseconds. More than it was needs `CAP_NET_ADMIN`.
    busy_poll(time: Duration) => SOL_SOCKET, SO_BUSY_POLL = 46, micros(time);
}
