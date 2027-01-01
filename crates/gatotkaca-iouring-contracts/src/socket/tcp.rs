//! Options of TCP.

use std::{ffi::OsStr, time::Duration};

use super::{
    options::options,
    sys::{IPPROTO_TCP, SOL_SOCKET},
    value::{flag, millis, name, number, seconds, unsigned},
};

options! {
    /// Send small pieces at once, and do not collect them while others are not acknowledged.
    tcp_nodelay(on: bool) => IPPROTO_TCP, TCP_NODELAY = 1, flag(on);
    /// Send only full segments, until this is off again or 200 ms went by.
    tcp_cork(on: bool) => IPPROTO_TCP, TCP_CORK = 3, flag(on);
    /// Acknowledge at once. The kernel turns it off again by itself.
    tcp_quickack(on: bool) => IPPROTO_TCP, TCP_QUICKACK = 12, flag(on);
    /// Ask a silent peer whether it is still there, and end the connection if it is not. When, is said by the three options below; the kernel
    /// begins after two hours.
    keepalive(on: bool) => SOL_SOCKET, SO_KEEPALIVE = 9, flag(on);
    /// After how much silence [`keepalive`](Self::keepalive) begins to ask, in seconds.
    tcp_keepalive_time(time: Duration) => IPPROTO_TCP, TCP_KEEPIDLE = 4, seconds(time);
    /// How long it waits between two questions, in seconds.
    tcp_keepalive_interval(time: Duration) => IPPROTO_TCP, TCP_KEEPINTVL = 5, seconds(time);
    /// After how many questions without an answer the connection ends.
    tcp_keepalive_retries(count: u32) => IPPROTO_TCP, TCP_KEEPCNT = 6, number(count);
    /// How long sent bytes may stay without an acknowledgement before the connection ends, in milliseconds. Zero: as long as the kernel tries.
    tcp_user_timeout(time: Duration) => IPPROTO_TCP, TCP_USER_TIMEOUT = 18, millis(time);
    /// How the speed is controlled, by name, such as `cubic` or `bbr`. The kernel must have it.
    tcp_congestion(algorithm: &str) => IPPROTO_TCP, TCP_CONGESTION = 13, name(OsStr::new(algorithm));
    /// The largest segment, in bytes.
    tcp_mss(bytes: u32) => IPPROTO_TCP, TCP_MAXSEG = 2, number(bytes);
    /// Say that there is room to send only while fewer bytes than this wait unsent. Less waits in the kernel, and what is sent is newer.
    tcp_notsent_lowat(bytes: u32) => IPPROTO_TCP, TCP_NOTSENT_LOWAT = 25, unsigned(bytes);
    /// Do not wait longer each time a segment of a connection with little traffic is lost again.
    tcp_thin_linear_timeouts(on: bool) => IPPROTO_TCP, TCP_THIN_LINEAR_TIMEOUTS = 16, flag(on);
    /// For a listener: accept a connection only once data came on it, or after about this long, in seconds.
    tcp_defer_accept(time: Duration) => IPPROTO_TCP, TCP_DEFER_ACCEPT = 9, seconds(time);
}
