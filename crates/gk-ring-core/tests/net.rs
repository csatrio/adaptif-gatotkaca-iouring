//! Sockets on a real ring: rows P50 to P53 of docs/PARITY.md.
#![cfg(all(feature = "net", not(miri)))] // io_uring is a system call miri does not know.

mod common;

use std::{
    io::{ErrorKind, Read as _, Write as _},
    net::{TcpListener, TcpStream, UdpSocket},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        linux::net::SocketAddrExt as _,
        unix::net::{SocketAddr as UnixAddress, UnixListener},
    },
    time::Duration,
};

use common::*;
use gk_ring_core::{
    net::{self, Address},
    ring::SharedFd,
};
use gk_ring_scheduler::Scheduler;

fn socket(family: i32) -> SharedFd {
    // SAFETY: a plain call; the result is checked and nobody else has it.
    unsafe {
        let fd = libc::socket(family, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
        assert!(fd >= 0);
        SharedFd::new(OwnedFd::from_raw_fd(fd))
    }
}

fn connected() -> (TcpStream, SharedFd) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    (client, SharedFd::new(listener.accept().unwrap().0))
}

#[test]
fn p50_p51_p52_p53_a_conversation_over_ip() {
    let ring = Scheduler::new(8).unwrap();
    for (family, local) in [(libc::AF_INET, "127.0.0.1:0"), (libc::AF_INET6, "[::1]:0")] {
        let listener = TcpListener::bind(local).unwrap();
        let address = listener.local_addr().unwrap();
        let listener = SharedFd::new(listener);
        let client = socket(family);
        let (accept, connect) = (net::accept(&ring, &listener, 0), net::connect(&ring, &client, address));
        block_on(&ring, async {
            connect.await.unwrap();
            let (server, peer) = accept.await.unwrap();
            // SAFETY: a plain call on an open socket.
            assert_eq!(unsafe { libc::fcntl(server.as_raw_fd(), libc::F_GETFD) }, libc::FD_CLOEXEC);
            let client = TcpStream::from(client.try_into_owned().unwrap());
            let Address::Ip(peer) = peer else { panic!("not an IP address: {peer:?}") };
            assert_eq!(peer, client.local_addr().unwrap());
            let client = SharedFd::new(client);
            assert_eq!(net::send(&ring, &client, "ping", 0).await.0.unwrap(), 4);
            let (n, buf) = net::recv(&ring, &server, Vec::with_capacity(16), 0).await;
            assert_eq!((n.unwrap(), buf.as_slice()), (4, &b"ping"[..]));
            drop(client);
            assert_eq!(net::recv(&ring, &server, buf, 0).await.0.unwrap(), 0, "the end of the stream");
        });
    }
}

#[test]
fn p52_p53_unix_addresses() {
    let ring = Scheduler::new(8).unwrap();
    let name = |what: &str| UnixAddress::from_abstract_name(format!("adaptif-gatotkaca-iouring-{}-{what}", std::process::id())).unwrap();
    let path = std::env::temp_dir().join(format!("adaptif-gatotkaca-iouring-{}.sock", std::process::id()));
    let _ = std::fs::remove_file(&path);
    for address in [name("listener"), UnixAddress::from_pathname(&path).unwrap()] {
        let listener = SharedFd::new(UnixListener::bind_addr(&address).unwrap());
        block_on(&ring, async {
            let unnamed = socket(libc::AF_UNIX);
            net::connect(&ring, &unnamed, address.clone()).await.unwrap();
            let Address::Unix(peer) = net::accept(&ring, &listener, 0).await.unwrap().1 else { panic!("not Unix") };
            assert!(peer.is_unnamed());
        });
    }
    std::fs::remove_file(&path).unwrap();
    // A client with a name, bound by hand: the standard library binds only listeners.
    let listener = SharedFd::new(UnixListener::bind_addr(&name("named")).unwrap());
    let client = socket(libc::AF_UNIX);
    // SAFETY: an address of `len` bytes made here: family, NUL, name.
    unsafe {
        let mut raw: libc::sockaddr_un = std::mem::zeroed();
        raw.sun_family = libc::AF_UNIX as u16;
        let peer = name("client");
        let bytes = peer.as_abstract_name().unwrap();
        bytes.iter().enumerate().for_each(|(i, &byte)| raw.sun_path[i + 1] = byte as libc::c_char);
        assert_eq!(libc::bind(client.as_raw_fd(), (&raw const raw).cast(), (3 + bytes.len()) as u32), 0);
    }
    block_on(&ring, async {
        net::connect(&ring, &client, name("named")).await.unwrap();
        let Address::Unix(peer) = net::accept(&ring, &listener, 0).await.unwrap().1 else { panic!("not Unix") };
        assert_eq!(peer.as_abstract_name(), name("client").as_abstract_name());
    });
}

#[test]
fn p50_receive_flags() {
    let ring = Scheduler::new(8).unwrap();
    let (mut client, server) = connected();
    client.write_all(b"abcdef").unwrap();
    block_on(&ring, async {
        assert_eq!(net::recv(&ring, &server, vec![0u8; 3], libc::MSG_PEEK).await.1, b"abc");
        assert_eq!(net::recv(&ring, &server, vec![0u8; 3], libc::MSG_WAITALL).await.1, b"abc");
        // The kernel throws these away: the buffer must not show what was in memory before.
        let mut buf = vec![0xAA; 8];
        buf.clear();
        let (n, buf) = net::recv(&ring, &server, buf, libc::MSG_TRUNC).await;
        assert_eq!((n.unwrap(), buf), (3, vec![0; 3]));
        let nothing = net::recv(&ring, &server, vec![0u8; 3], libc::MSG_DONTWAIT).await;
        assert_eq!(nothing.0.unwrap_err().kind(), ErrorKind::WouldBlock);

        let (a, b) = (UdpSocket::bind("127.0.0.1:0").unwrap(), UdpSocket::bind("127.0.0.1:0").unwrap());
        a.send_to(b"a long message", b.local_addr().unwrap()).unwrap();
        let (n, buf) = net::recv(&ring, &SharedFd::new(b), vec![0u8; 6].into_boxed_slice(), libc::MSG_TRUNC).await;
        assert_eq!((n.unwrap(), &buf[..]), (14, &b"a long"[..]));
    });
}

#[test]
fn p51_a_connection_that_is_gone_is_an_error_not_a_signal() {
    // Rust ignores SIGPIPE at the start; here it would end the process.
    // SAFETY: the default action of a signal.
    unsafe { libc::signal(libc::SIGPIPE, libc::SIG_DFL) };
    let ring = Scheduler::new(8).unwrap();
    let (client, server) = connected();
    drop(client);
    block_on(&ring, async {
        for _ in 0..10 {
            if let Err(error) = net::send(&ring, &server, "x", 0).await.0 {
                if error.raw_os_error() == Some(libc::EPIPE) {
                    return;
                }
                assert_eq!(error.kind(), ErrorKind::ConnectionReset);
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        panic!("no EPIPE");
    });
}

#[test]
fn p53_connecting_to_nobody() {
    let ring = Scheduler::new(8).unwrap();
    let address = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    block_on(&ring, async {
        assert_eq!(net::connect(&ring, &socket(libc::AF_INET), address).await.unwrap_err().kind(), ErrorKind::ConnectionRefused);
        let other = net::connect(&ring, &socket(libc::AF_INET), Address::Other(40)).await;
        assert_eq!(other.unwrap_err().raw_os_error(), Some(libc::EAFNOSUPPORT));
    });
}

#[test]
fn p12_a_connection_nobody_waits_for_is_closed() {
    let ring = Scheduler::new(8).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let accept = net::accept(&ring, &SharedFd::new(listener), 0);
    ring.submit().unwrap();
    drop(accept);
    ring.submit().unwrap();
    client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    assert_eq!(client.read(&mut [0]).unwrap(), 0, "closed by the ring, not left open");
}
