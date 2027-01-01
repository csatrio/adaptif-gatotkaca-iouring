//! `SocketOptions` of `gatotkaca-iouring-contracts` against the real kernel. The numbers it has are compared with those of `libc`, by reading each option
//! back. Here, as the contracts have no dependency, not even for tests.
#![cfg(not(miri))] // Miri knows few options.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    ffi::c_int,
    io,
    net::{Ipv4Addr, Ipv6Addr, TcpListener, TcpStream, UdpSocket},
    os::{
        fd::{AsFd, AsRawFd, FromRawFd, OwnedFd},
        unix::net::UnixDatagram,
    },
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::socket::{Interface, Linger, SocketOptions};
use gatotkaca_iouring_core::ring::SharedFd;
use gatotkaca_iouring_scheduler::timers::timeout;
use gatotkaca_iouring_streams::net;
use libc::{IPPROTO_IP as IP, IPPROTO_IPV6 as V6, IPPROTO_TCP as TCP, IPPROTO_UDP as UDP, SOL_SOCKET as ANY};

fn options() -> SocketOptions {
    SocketOptions::new()
}

/// A socket that is neither bound nor connected.
fn socket(family: c_int, kind: c_int) -> io::Result<OwnedFd> {
    // SAFETY: a plain call; the result is checked and nobody else has it.
    unsafe {
        let fd = libc::socket(family, kind | libc::SOCK_CLOEXEC, 0);
        if fd < 0 { Err(io::Error::last_os_error()) } else { Ok(OwnedFd::from_raw_fd(fd)) }
    }
}

/// The value of an option, as many bytes as the kernel has.
fn read(socket: &impl AsFd, level: c_int, number: c_int) -> io::Result<Vec<u8>> {
    let (mut bytes, mut len) = ([0u8; 64], 64);
    // SAFETY: the kernel writes at most `len` bytes, which are there.
    let got = unsafe { libc::getsockopt(socket.as_fd().as_raw_fd(), level, number, bytes.as_mut_ptr().cast(), &raw mut len) };
    if got == 0 { Ok(bytes[..len as usize].to_vec()) } else { Err(io::Error::last_os_error()) }
}

/// An option that is an `int`, or a byte, as some of IPv4 are when they fit.
fn int(socket: &impl AsFd, level: c_int, number: c_int) -> Test<c_int> {
    let bytes = read(socket, level, number)?;
    Ok(match bytes[..] {
        [byte] => byte.into(),
        [a, b, c, d] => c_int::from_ne_bytes([a, b, c, d]),
        _ => return Err(Failure::missing("an int")),
    })
}

/// What an option is called, how it is set, and where and with which value it is found then.
type Case = (&'static str, SocketOptions, c_int, c_int, c_int);

/// Set each option on a socket of its own and read it back. The value was another before, so that it is this option that did it.
fn each_is_read_back(family: c_int, kind: c_int, cases: &[Case]) -> Test {
    for (name, options, level, number, expected) in cases {
        let socket = socket(family, kind)?;
        assert_ne!(int(&socket, *level, *number)?, *expected, "{name} before");
        options.apply(&socket)?;
        assert_eq!(int(&socket, *level, *number)?, *expected, "{name}");
    }
    Ok(())
}

#[test]
fn the_options_of_every_socket() -> Test {
    // Twice of what was asked is what the kernel tells.
    let cases = [
        ("reuse_address", options().reuse_address(true), ANY, libc::SO_REUSEADDR, 1),
        ("reuse_port", options().reuse_port(true), ANY, libc::SO_REUSEPORT, 1),
        ("recv_buffer_size", options().recv_buffer_size(20_000), ANY, libc::SO_RCVBUF, 40_000),
        ("send_buffer_size", options().send_buffer_size(30_000), ANY, libc::SO_SNDBUF, 60_000),
        ("out_of_band_inline", options().out_of_band_inline(true), ANY, libc::SO_OOBINLINE, 1),
        ("priority", options().priority(5), ANY, libc::SO_PRIORITY, 5),
        ("cpu_affinity", options().cpu_affinity(0), ANY, libc::SO_INCOMING_CPU, 0),
        ("keepalive", options().keepalive(true), ANY, libc::SO_KEEPALIVE, 1),
        ("other", options().other(ANY, libc::SO_RCVLOWAT, 9), ANY, libc::SO_RCVLOWAT, 9),
    ];
    each_is_read_back(libc::AF_INET, libc::SOCK_STREAM, &cases)?;

    let socket = TcpListener::bind("127.0.0.1:0")?;
    options().bind_device("lo").apply(&socket)?;
    assert_eq!(read(&socket, ANY, libc::SO_BINDTODEVICE)?, b"lo\0");
    Ok(())
}

/// Without the right to them the kernel says so, which it does only after it knew the option. As root of a namespace the values are read back:
/// `unshare -rn cargo test --offline -p gatotkaca-iouring-streams --test socket_options`.
#[test]
fn the_options_that_need_a_right() -> Test {
    for (name, options, level, number, expected) in [
        ("mark", options().mark(0x8000_0001), ANY, libc::SO_MARK, 0x8000_0001_u32 as c_int),
        ("busy_poll", options().busy_poll(Duration::from_micros(60)), ANY, libc::SO_BUSY_POLL, 60),
        ("ip_transparent_v4", options().ip_transparent_v4(true), IP, libc::IP_TRANSPARENT, 1),
        ("ip_transparent_v6", options().ip_transparent_v6(true), V6, libc::IPV6_TRANSPARENT, 1),
    ] {
        let socket = socket(if level == V6 { libc::AF_INET6 } else { libc::AF_INET }, libc::SOCK_STREAM)?;
        assert_ne!(int(&socket, level, number)?, expected, "{name} before");
        match options.apply(&socket).map_err(io::Error::from) {
            Ok(()) => assert_eq!(int(&socket, level, number)?, expected, "{name}"),
            Err(error) => assert_eq!(error.raw_os_error(), Some(libc::EPERM), "{name}"),
        }
    }
    Ok(())
}

#[test]
fn the_options_of_ip() -> Test {
    let v4 = [
        ("ttl_v4", options().ttl_v4(9), IP, libc::IP_TTL, 9),
        ("min_ttl_v4", options().min_ttl_v4(8), IP, libc::IP_MINTTL, 8),
        ("tos_v4", options().tos_v4(0x10), IP, libc::IP_TOS, 0x10),
        ("freebind_v4", options().freebind_v4(true), IP, libc::IP_FREEBIND, 1),
    ];
    each_is_read_back(libc::AF_INET, libc::SOCK_STREAM, &v4)?;
    let v6 = [
        ("unicast_hops_v6", options().unicast_hops_v6(7), V6, libc::IPV6_UNICAST_HOPS, 7),
        ("min_hopcount_v6", options().min_hopcount_v6(6), V6, libc::IPV6_MINHOPCOUNT, 6),
        ("tclass_v6", options().tclass_v6(0x20), V6, libc::IPV6_TCLASS, 0x20),
        ("only_v6", options().only_v6(true), V6, libc::IPV6_V6ONLY, 1),
        ("freebind_v6", options().freebind_v6(true), V6, libc::IPV6_FREEBIND, 1),
    ];
    each_is_read_back(libc::AF_INET6, libc::SOCK_STREAM, &v6)?;
    each_is_read_back(libc::AF_INET, libc::SOCK_DGRAM, &[("recv_tos_v4", options().recv_tos_v4(true), IP, libc::IP_RECVTOS, 1)])?;
    let messages = [
        ("recv_tclass_v6", options().recv_tclass_v6(true), V6, libc::IPV6_RECVTCLASS, 1),
        ("recv_hoplimit_v6", options().recv_hoplimit_v6(true), V6, libc::IPV6_RECVHOPLIMIT, 1),
    ];
    each_is_read_back(libc::AF_INET6, libc::SOCK_DGRAM, &messages)
}

#[test]
fn the_options_of_tcp() -> Test {
    let time = Duration::from_millis;
    let cases = [
        ("tcp_nodelay", options().tcp_nodelay(true), TCP, libc::TCP_NODELAY, 1),
        ("tcp_cork", options().tcp_cork(true), TCP, libc::TCP_CORK, 1),
        // It is on to begin with.
        ("tcp_quickack", options().tcp_quickack(false), TCP, libc::TCP_QUICKACK, 0),
        ("tcp_keepalive_time", options().tcp_keepalive_time(time(10_001)), TCP, libc::TCP_KEEPIDLE, 11),
        ("tcp_keepalive_interval", options().tcp_keepalive_interval(time(3000)), TCP, libc::TCP_KEEPINTVL, 3),
        ("tcp_keepalive_retries", options().tcp_keepalive_retries(4), TCP, libc::TCP_KEEPCNT, 4),
        ("tcp_user_timeout", options().tcp_user_timeout(time(1234)), TCP, libc::TCP_USER_TIMEOUT, 1234),
        ("tcp_mss", options().tcp_mss(1000), TCP, libc::TCP_MAXSEG, 1000),
        ("tcp_notsent_lowat", options().tcp_notsent_lowat(16_384), TCP, libc::TCP_NOTSENT_LOWAT, 16_384),
        ("tcp_thin_linear_timeouts", options().tcp_thin_linear_timeouts(true), TCP, libc::TCP_THIN_LINEAR_TIMEOUTS, 1),
        // The kernel counts it in tries, of which the first lasts a second.
        ("tcp_defer_accept", options().tcp_defer_accept(time(900)), TCP, libc::TCP_DEFER_ACCEPT, 1),
    ];
    each_is_read_back(libc::AF_INET, libc::SOCK_STREAM, &cases)?;

    // `reno` is a part of every kernel.
    let socket = socket(libc::AF_INET, libc::SOCK_STREAM)?;
    options().tcp_congestion("reno").apply(&socket)?;
    assert!(read(&socket, TCP, libc::TCP_CONGESTION)?.starts_with(b"reno\0"));
    let unknown = options().tcp_congestion("no-such").apply(&socket).map_err(io::Error::from);
    assert_eq!(unknown.err().and_then(|error| error.raw_os_error()), Some(libc::ENOENT));
    Ok(())
}

#[test]
fn the_options_of_udp_and_unix() -> Test {
    let v4 = [
        ("broadcast", options().broadcast(true), ANY, libc::SO_BROADCAST, 1),
        ("udp_segment", options().udp_segment(1200), UDP, libc::UDP_SEGMENT, 1200),
        ("multicast_ttl_v4", options().multicast_ttl_v4(3), IP, libc::IP_MULTICAST_TTL, 3),
        ("multicast_loop_v4", options().multicast_loop_v4(false), IP, libc::IP_MULTICAST_LOOP, 0),
        ("multicast_all_v4", options().multicast_all_v4(false), IP, libc::IP_MULTICAST_ALL, 0),
    ];
    each_is_read_back(libc::AF_INET, libc::SOCK_DGRAM, &v4)?;
    let v6 = [
        ("multicast_if_v6", options().multicast_if_v6(1), V6, libc::IPV6_MULTICAST_IF, 1),
        ("multicast_hops_v6", options().multicast_hops_v6(4), V6, libc::IPV6_MULTICAST_HOPS, 4),
        ("multicast_loop_v6", options().multicast_loop_v6(false), V6, libc::IPV6_MULTICAST_LOOP, 0),
        // `libc` does not have it for this target: `linux/in6.h`.
        ("multicast_all_v6", options().multicast_all_v6(false), V6, 29, 0),
    ];
    each_is_read_back(libc::AF_INET6, libc::SOCK_DGRAM, &v6)?;
    let unix = [
        ("passcred", options().passcred(true), ANY, libc::SO_PASSCRED, 1),
        // Nor this one: `asm-generic/socket.h`.
        ("passpidfd", options().passpidfd(true), ANY, 76, 1),
    ];
    each_is_read_back(libc::AF_UNIX, libc::SOCK_DGRAM, &unix)
}

#[test]
fn times_are_those_of_the_standard_library() -> Test {
    let socket = UdpSocket::bind("127.0.0.1:0")?;
    let (short, long) = (Duration::from_millis(1500), Duration::from_secs(20));
    options().recv_timeout(short).send_timeout(long).apply(&socket)?;
    // The kernel counts in ticks of up to 10 ms.
    let near = |time: Option<Duration>, wanted: Duration| time.is_some_and(|time| time.abs_diff(wanted) <= Duration::from_millis(10));
    assert!(near(socket.read_timeout()?, short) && near(socket.write_timeout()?, long));
    options().recv_timeout(Duration::MAX).apply(&socket)?;
    assert_eq!(socket.read_timeout()?, None);

    for (linger, onoff, seconds) in [(Linger::For(short), 1, 2), (Linger::For(Duration::ZERO), 1, 0), (Linger::Off, 0, 0)] {
        options().linger(linger).apply(&socket)?;
        let expected = [onoff, seconds].map(c_int::to_ne_bytes).concat();
        assert_eq!(read(&socket, ANY, libc::SO_LINGER)?, expected, "{linger:?}");
    }
    Ok(())
}

/// Whether a message to `group` arrives at `receiver`. One that is sent straight to it afterwards says when to stop waiting.
fn arrives(sender: &UdpSocket, receiver: &UdpSocket, group: Ipv4Addr, home: Ipv4Addr) -> Test<bool> {
    let port = receiver.local_addr()?.port();
    receiver.set_read_timeout(Some(Duration::from_secs(5)))?;
    sender.send_to(b"group", (group, port))?;
    sender.send_to(b"end", (home, port))?;
    let mut buf = [0; 8];
    let mut came = false;
    loop {
        let len = receiver.recv(&mut buf)?;
        match &buf[..len] {
            b"end" => return Ok(came),
            message => came |= message == b"group",
        }
    }
}

#[test]
fn groups_are_joined_and_left() -> Test {
    let (home, any) = (Ipv4Addr::LOCALHOST, Ipv4Addr::UNSPECIFIED);
    let sender = UdpSocket::bind((home, 0))?;
    // SAFETY: a plain call with a text that ends with a zero.
    let lo = unsafe { libc::if_nametoindex(c"lo".as_ptr()) };
    for (number, interface) in [Interface::Address(home), Interface::Index(lo)].into_iter().enumerate() {
        let group = Ipv4Addr::new(239, 255, 71, number as u8 + 1);
        options().multicast_if_v4(interface).apply(&sender)?;
        // Without `multicast_all_v4(false)` it would also get what others on this machine joined.
        let receiver = UdpSocket::bind((any, 0))?;
        options().multicast_all_v4(false).apply(&receiver)?;
        assert!(!arrives(&sender, &receiver, group, home)?, "{interface:?}: not joined yet");
        options().join_multicast_v4(group, interface).apply(&receiver)?;
        assert!(arrives(&sender, &receiver, group, home)?, "{interface:?}: joined");
        options().leave_multicast_v4(group, interface).apply(&receiver)?;
        assert!(!arrives(&sender, &receiver, group, home)?, "{interface:?}: left");
    }

    // Only from one sender.
    let (group, stranger) = (Ipv4Addr::new(232, 71, 0, 1), Ipv4Addr::new(127, 0, 0, 2));
    let receiver = UdpSocket::bind((any, 0))?;
    options().multicast_all_v4(false).join_ssm_v4(group, stranger, home).apply(&receiver)?;
    assert!(!arrives(&sender, &receiver, group, home)?, "of another sender");
    options().join_ssm_v4(group, home, home).apply(&receiver)?;
    assert!(arrives(&sender, &receiver, group, home)?, "of this one");
    options().leave_ssm_v4(group, home, home).apply(&receiver)?;
    assert!(!arrives(&sender, &receiver, group, home)?, "of this one no longer");

    // The loopback interface has no route for groups of IPv6, so ask the kernel who joined.
    let group = Ipv6Addr::new(0xff01, 0, 0, 0, 0, 0, 0, 0x7171);
    let joined = || -> io::Result<bool> {
        let hex: String = group.octets().iter().map(|byte| format!("{byte:02x}")).collect();
        let groups = std::fs::read_to_string("/proc/self/net/igmp6")?;
        Ok(groups.lines().any(|line| line.split_whitespace().take(3).eq([lo.to_string().as_str(), "lo", &hex])))
    };
    let receiver = UdpSocket::bind((Ipv6Addr::LOCALHOST, 0))?;
    assert!(!joined()?, "not joined yet");
    options().join_multicast_v6(group, lo).apply(&receiver)?;
    assert!(joined()?, "joined");
    options().leave_multicast_v6(group, lo).apply(&receiver)?;
    assert!(!joined()?, "left");
    Ok(())
}

#[test]
fn they_are_set_in_order_up_to_the_first_that_is_refused() -> Test {
    // The type of service sets the priority: the later one holds.
    let priority = |options: SocketOptions| -> Test<c_int> {
        let socket = socket(libc::AF_INET, libc::SOCK_DGRAM)?;
        options.apply(&socket)?;
        int(&socket, ANY, libc::SO_PRIORITY)
    };
    assert_eq!(priority(options().tos_v4(0x10).priority(3))?, 3);
    assert_ne!(priority(options().priority(3).tos_v4(0x10))?, 3);

    let socket = UnixDatagram::unbound()?;
    let before = int(&socket, ANY, libc::SO_SNDBUF)?;
    let list = options().passcred(true).tcp_nodelay(true).send_buffer_size(10_000);
    let Err(refused) = list.apply(&socket) else { return Err(Failure::missing("the error")) };
    assert_eq!(refused.option(), "TCP_NODELAY");
    assert_eq!(refused.to_string(), format!("the option TCP_NODELAY was refused: {}", io::Error::from_raw_os_error(libc::EOPNOTSUPP)));
    assert_eq!(io::Error::from(refused).raw_os_error(), Some(libc::EOPNOTSUPP));
    assert_eq!((int(&socket, ANY, libc::SO_PASSCRED)?, int(&socket, ANY, libc::SO_SNDBUF)?), (1, before));

    // What would become another value does not reach the kernel.
    for (name, wrong) in [
        ("SO_RCVBUF", options().recv_buffer_size(u32::MAX)),
        ("SO_BINDTODEVICE", options().bind_device("lo\0")),
        ("SO_RCVTIMEO_NEW", options().recv_timeout(Duration::ZERO)),
        ("IP_ADD_MEMBERSHIP", options().join_multicast_v4(Ipv4Addr::new(239, 1, 1, 1), Interface::Index(u32::MAX))),
    ] {
        let Err(refused) = wrong.apply(&socket) else { return Err(Failure::missing(name)) };
        assert_eq!(refused.option(), name);
        let error = io::Error::from(refused);
        assert_eq!((error.kind(), error.raw_os_error()), (io::ErrorKind::InvalidInput, None), "{name}");
    }
    Ok(())
}

/// The sockets of the ring take them as those of the standard library do, and a connection has what its listener had.
#[test]
fn a_socket_of_the_ring_takes_them() -> Test {
    on_ring(|ring| {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        options().tcp_nodelay(true).recv_timeout(Duration::from_millis(30)).apply(&listener)?;
        let listener = net::TcpListener::from_std(ring, listener)?;
        let client = SharedFd::new(TcpStream::connect(listener.local_addr()?)?);
        options().tcp_keepalive_retries(3).apply(&client)?;
        assert_eq!(int(&client, TCP, libc::TCP_KEEPCNT)?, 3);
        let (server, _) = block_on(ring, listener.accept())?;
        assert!(server.nodelay()?);
        options().ttl_v4(5).apply(&server)?;
        assert_eq!(server.ttl()?, 5);
        let (read, _) = block_on(ring, server.read(Vec::with_capacity(1)));
        assert_eq!(read.map_err(|error| error.kind()), Err(io::ErrorKind::WouldBlock), "the limit was read when the socket was taken over");
        Ok(())
    })
}

/// Whether it is there, or the error of the kernel.
fn errno<T>(result: io::Result<T>) -> Result<(), Option<i32>> {
    result.map(drop).map_err(|error| error.raw_os_error())
}

/// These do nothing for a socket that is already bound.
#[test]
fn bind_sets_them_before() -> Test {
    on_ring(|ring| {
        let (home, shared) = ("127.0.0.1:0", options().reuse_port(true));
        let tcp = net::TcpListener::bind(ring, home, &shared)?;
        let place = tcp.local_addr()?;
        net::TcpListener::bind(ring, place, &shared)?;
        assert_eq!(errno(net::TcpListener::bind(ring, place, &options())), Err(Some(libc::EADDRINUSE)));
        let udp = net::UdpSocket::bind(ring, home, &shared)?;
        let place = udp.local_addr()?;
        net::UdpSocket::bind(ring, place, &shared)?;
        assert_eq!(errno(net::UdpSocket::bind(ring, place, &options())), Err(Some(libc::EADDRINUSE)));

        // The port of IPv4 stays free.
        let v6 = net::TcpListener::bind(ring, "[::]:0", &options().only_v6(true))?;
        net::TcpListener::bind(ring, ("0.0.0.0", v6.local_addr()?.port()), &options())?;
        let nowhere = "192.0.2.1:0";
        net::UdpSocket::bind(ring, nowhere, &options().freebind_v4(true))?;
        assert_eq!(errno(net::UdpSocket::bind(ring, nowhere, &options())), Err(Some(libc::EADDRNOTAVAIL)));

        // The caller has the last word on what the standard library sets.
        let strict = net::TcpListener::bind(ring, home, &options().reuse_address(false))?;
        assert_eq!((int(&strict, ANY, libc::SO_REUSEADDR)?, int(&tcp, ANY, libc::SO_REUSEADDR)?), (0, 1));
        Ok(())
    })
}

/// Each function that takes options sets them, and the limits of time are kept, which only the socket here can do.
#[test]
fn whatever_binds_or_connects_takes_them() -> Test {
    on_ring(|ring| {
        const LIMIT: Duration = Duration::from_millis(30);
        let list = options().priority(4).recv_timeout(LIMIT).send_timeout(4 * LIMIT);
        let place = |what: &str| std::env::temp_dir().join(format!("gk-options-{}-{what}", std::process::id()));
        let abstract_name = |what: &str| -> io::Result<_> {
            use std::os::linux::net::SocketAddrExt;
            std::os::unix::net::SocketAddr::from_abstract_name(format!("gk-options-{}-{what}", std::process::id()))
        };
        let (at_stream, at_datagram) = (place("stream"), place("datagram"));
        macro_rules! check {
            ($socket:expr) => {{
                let socket = $socket;
                assert_eq!(int(&socket, ANY, libc::SO_PRIORITY)?, 4);
                let near = |time: Option<Duration>, wanted: Duration| time.is_some_and(|time| time.abs_diff(wanted) <= LIMIT / 3);
                assert!(near(socket.read_timeout()?, LIMIT) && near(socket.write_timeout()?, 4 * LIMIT));
                socket
            }};
        }
        block_on(ring, async {
            let waited = |result: io::Result<usize>| result.map_err(|error| error.kind()) == Err(io::ErrorKind::WouldBlock);
            let tcp = net::TcpListener::bind(ring, "127.0.0.1:0", &list)?;
            assert_eq!(int(&tcp, ANY, libc::SO_PRIORITY)?, 4);
            let none = tcp.accept().await.map(drop).map_err(|error| error.kind());
            assert_eq!(none, Err(io::ErrorKind::WouldBlock), "a listener keeps the limit too");
            let address = tcp.local_addr()?;
            assert!(waited(check!(net::TcpStream::connect(ring, address, &list).await?).read(vec![0; 1]).await.0));
            let stream = check!(net::TcpStream::connect_timeout(ring, &address, Duration::from_secs(5), &list).await?);
            assert!(waited(stream.read(vec![0; 1]).await.0));
            assert!(waited(check!(net::UdpSocket::bind(ring, "127.0.0.1:0", &list)?).recv(vec![0; 1]).await.0));

            let _ = (std::fs::remove_file(&at_stream), std::fs::remove_file(&at_datagram));
            let unix = net::UnixListener::bind(ring, &at_stream, &list)?;
            let named = net::UnixListener::bind_addr(ring, &abstract_name("stream")?, &list)?;
            assert_eq!((int(&unix, ANY, libc::SO_PRIORITY)?, int(&named, ANY, libc::SO_PRIORITY)?), (4, 4));
            assert!(waited(check!(net::UnixStream::connect(ring, &at_stream, &list).await?).read(vec![0; 1]).await.0));
            assert!(waited(check!(net::UnixStream::connect_addr(ring, &abstract_name("stream")?, &list).await?).read(vec![0; 1]).await.0));
            assert!(waited(check!(net::UnixDatagram::bind(ring, &at_datagram, &list)?).recv(vec![0; 1]).await.0));
            assert!(waited(check!(net::UnixDatagram::bind_addr(ring, &abstract_name("datagram")?, &list)?).recv(vec![0; 1]).await.0));
            std::fs::remove_file(&at_stream)?;
            std::fs::remove_file(&at_datagram)?;
            Test::Ok(())
        })
    })
}

/// As the kernel does with `connect(2)`. Both listeners have as many connections as may wait there, and take none.
#[test]
fn a_connect_waits_no_longer_than_a_send_may() -> Test {
    on_ring(|ring| {
        const LIMIT: Duration = Duration::from_millis(60);
        let limited = options().send_timeout(LIMIT);
        let place = std::env::temp_dir().join(format!("gk-options-{}-full", std::process::id()));
        let _ = std::fs::remove_file(&place);
        let (tcp, unix) = (TcpListener::bind("127.0.0.1:0")?, std::os::unix::net::UnixListener::bind(&place)?);
        for fd in [tcp.as_raw_fd(), unix.as_raw_fd()] {
            // SAFETY: a plain call on an open socket.
            assert_eq!(unsafe { libc::listen(fd, 0) }, 0);
        }
        let address = tcp.local_addr()?;
        let _first = (TcpStream::connect(address)?, std::os::unix::net::UnixStream::connect(&place)?);
        let timed = |result: Result<io::Result<()>, _>, start: Instant| {
            let waited = start.elapsed();
            assert!(matches!(&result, Ok(Err(error)) if error.kind() == io::ErrorKind::WouldBlock), "{result:?}");
            assert!(waited >= LIMIT && waited < 10 * LIMIT, "{waited:?}");
        };
        let long = Duration::from_secs(2);
        let start = Instant::now();
        let connect = net::TcpStream::connect(ring, address, &limited);
        timed(block_on(ring, timeout(&**ring, long, connect)).map(|result| result.map(drop)), start);
        let start = Instant::now();
        let connect = net::UnixStream::connect(ring, &place, &limited);
        timed(block_on(ring, timeout(&**ring, long, connect)).map(|result| result.map(drop)), start);
        std::fs::remove_file(&place)?;
        // Its own limit counts.
        let options = options().send_timeout(Duration::from_millis(1));
        let result = block_on(ring, net::TcpStream::connect_timeout(ring, &address, LIMIT, &options));
        assert_eq!(result.map(drop).map_err(|error| error.kind()), Err(io::ErrorKind::TimedOut));
        Ok(())
    })
}

#[test]
fn one_that_is_refused_is_the_error() -> Test {
    on_ring(|ring| {
        let of_tcp = options().tcp_nodelay(true);
        assert_eq!(errno(net::UdpSocket::bind(ring, "127.0.0.1:0", &of_tcp)), Err(Some(libc::ENOPROTOOPT)));
        // Nothing was made there.
        let place = std::env::temp_dir().join(format!("gk-options-{}-refused", std::process::id()));
        assert_eq!(errno(net::UnixListener::bind(ring, &place, &of_tcp)), Err(Some(libc::EOPNOTSUPP)));
        assert!(!place.exists());

        // The next address is tried, as after any other error: this option is for IPv6.
        let of_v6 = options().only_v6(true);
        let addresses: [std::net::SocketAddr; 2] = ["127.0.0.1:0".parse()?, "[::1]:0".parse()?];
        let listener = net::TcpListener::bind(ring, &addresses[..], &of_v6)?;
        assert!(listener.local_addr()?.is_ipv6());
        let other = net::TcpListener::bind(ring, "127.0.0.1:0", &options())?;
        let both = [other.local_addr()?, listener.local_addr()?];
        let client = block_on(ring, net::TcpStream::connect(ring, &both[..], &of_v6))?;
        assert_eq!(client.peer_addr()?, both[1]);
        assert_eq!(errno(block_on(ring, net::TcpStream::connect(ring, both[0], &of_v6))), Err(Some(libc::ENOPROTOOPT)));
        Ok(())
    })
}
