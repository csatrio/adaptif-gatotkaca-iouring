//! Sockets on a real ring: rows P50 to P53 of docs/PARITY.md.
#![cfg(all(feature = "net", not(miri)))] // io_uring is a system call miri does not know.

mod common;
#[path = "common/faults.rs"]
mod faults;

use std::{
    io::{self, ErrorKind, Read as _, Write as _},
    net::{TcpListener, TcpStream, UdpSocket},
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd},
        linux::net::SocketAddrExt as _,
        unix::net::{SocketAddr as UnixAddress, UnixDatagram, UnixListener, UnixStream},
    },
    task::Poll,
    time::Duration,
};

use common::*;
use gatotkaca_iouring_contracts::buf::{IoBufMut as _, Slice};
use gatotkaca_iouring_core::{
    net::{self, Address},
    ring::SharedFd,
};

fn socket(family: i32) -> SharedFd {
    // SAFETY: a plain call; the result is checked and nobody else has it.
    unsafe {
        let fd = libc::socket(family, libc::SOCK_STREAM | libc::SOCK_CLOEXEC, 0);
        assert!(fd >= 0);
        SharedFd::new(OwnedFd::from_raw_fd(fd))
    }
}

fn connected() -> io::Result<(TcpStream, SharedFd)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let client = TcpStream::connect(listener.local_addr()?)?;
    Ok((client, SharedFd::new(listener.accept()?.0)))
}

#[test]
fn p50_p51_p52_p53_a_conversation_over_ip() -> Test {
    on_ring(|ring| {
        for (family, local) in [(libc::AF_INET, "127.0.0.1:0"), (libc::AF_INET6, "[::1]:0")] {
            let listener = TcpListener::bind(local)?;
            let address = listener.local_addr()?;
            let listener = SharedFd::new(listener);
            let client = socket(family);
            let (accept, connect) = (net::accept(ring, &listener, 0), net::connect(ring, &client, address));
            block_on(ring, async {
                connect.await?;
                let (server, peer) = accept.await?;
                // SAFETY: a plain call on an open socket.
                assert_eq!(unsafe { libc::fcntl(server.as_raw_fd(), libc::F_GETFD) }, libc::FD_CLOEXEC);
                let client = TcpStream::from(client.try_into_owned().map_err(|_| Failure::missing("the only handle"))?);
                let Address::Ip(peer) = peer else { panic!("not an IP address: {peer:?}") };
                assert_eq!(peer, client.local_addr()?);
                let client = SharedFd::new(client);
                assert_eq!(net::send(ring, &client, "ping", 0).await.0?, 4);
                let (n, buf) = net::recv(ring, &server, Vec::with_capacity(16), 0).await;
                assert_eq!((n?, buf.as_slice()), (4, &b"ping"[..]));
                drop(client);
                assert_eq!(net::recv(ring, &server, buf, 0).await.0?, 0, "the end of the stream");
                Test::Ok(())
            })?;
        }
        Ok(())
    })
}

#[test]
fn p52_p53_unix_addresses() -> Test {
    on_ring(|ring| {
        let name = |what: &str| UnixAddress::from_abstract_name(format!("adaptif-gatotkaca-iouring-{}-{what}", std::process::id()));
        let path = std::env::temp_dir().join(format!("adaptif-gatotkaca-iouring-{}.sock", std::process::id()));
        let _ = std::fs::remove_file(&path);
        for address in [name("listener")?, UnixAddress::from_pathname(&path)?] {
            let listener = SharedFd::new(UnixListener::bind_addr(&address)?);
            block_on(ring, async {
                let unnamed = socket(libc::AF_UNIX);
                net::connect(ring, &unnamed, address.clone()).await?;
                let Address::Unix(peer) = net::accept(ring, &listener, 0).await?.1 else { panic!("not Unix") };
                assert!(peer.is_unnamed());
                Test::Ok(())
            })?;
        }
        std::fs::remove_file(&path)?;
        // A client with a name, bound by hand: the standard library binds only listeners.
        let listener = SharedFd::new(UnixListener::bind_addr(&name("named")?)?);
        let client = socket(libc::AF_UNIX);
        // SAFETY: an address of `len` bytes made here: family, NUL, name.
        unsafe {
            let mut raw: libc::sockaddr_un = std::mem::zeroed();
            raw.sun_family = libc::AF_UNIX as u16;
            let peer = name("client")?;
            let bytes = peer.as_abstract_name().ok_or_else(|| Failure::missing("the name"))?;
            bytes.iter().enumerate().for_each(|(i, &byte)| raw.sun_path[i + 1] = byte as libc::c_char);
            assert_eq!(libc::bind(client.as_raw_fd(), (&raw const raw).cast(), (3 + bytes.len()) as u32), 0);
        }
        block_on(ring, async {
            net::connect(ring, &client, name("named")?).await?;
            let Address::Unix(peer) = net::accept(ring, &listener, 0).await?.1 else { panic!("not Unix") };
            assert_eq!(peer.as_abstract_name(), name("client")?.as_abstract_name());
            Test::Ok(())
        })?;
        Ok(())
    })
}

#[test]
fn p50_receive_flags() -> Test {
    on_ring(|ring| {
        let (mut client, server) = connected()?;
        client.write_all(b"abcdef")?;
        block_on(ring, async {
            assert_eq!(net::recv(ring, &server, vec![0u8; 3], libc::MSG_PEEK).await.1, b"abc");
            assert_eq!(net::recv(ring, &server, vec![0u8; 3], libc::MSG_WAITALL).await.1, b"abc");
            // The kernel throws these away: the buffer must not show what was in memory before.
            let mut buf = vec![0xAA; 8];
            buf.clear();
            let (n, buf) = net::recv(ring, &server, buf, libc::MSG_TRUNC).await;
            assert_eq!((n?, buf), (3, vec![0; 3]));
            let nothing = net::recv(ring, &server, vec![0u8; 3], libc::MSG_DONTWAIT).await;
            assert_eq!(kind(nothing.0), Some(ErrorKind::WouldBlock));

            let (a, b) = (UdpSocket::bind("127.0.0.1:0")?, UdpSocket::bind("127.0.0.1:0")?);
            a.send_to(b"a long message", b.local_addr()?)?;
            let (n, buf) = net::recv(ring, &SharedFd::new(b), vec![0u8; 6].into_boxed_slice(), libc::MSG_TRUNC).await;
            assert_eq!((n?, &buf[..]), (14, &b"a long"[..]));
            Test::Ok(())
        })?;
        Ok(())
    })
}

#[test]
fn p51_a_connection_that_is_gone_is_an_error_not_a_signal() -> Test {
    on_ring(|ring| {
        // Rust ignores SIGPIPE at the start; here it would end the process.
        // SAFETY: the default action of a signal.
        unsafe { libc::signal(libc::SIGPIPE, libc::SIG_DFL) };
        let (client, server) = connected()?;
        drop(client);
        block_on(ring, async {
            for _ in 0..10 {
                if let Err(error) = net::send(ring, &server, "x", 0).await.0 {
                    if error.raw_os_error() == Some(libc::EPIPE) {
                        return;
                    }
                    assert_eq!(error.kind(), ErrorKind::ConnectionReset);
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            panic!("no EPIPE");
        });
        Ok(())
    })
}

#[test]
fn p53_connecting_to_nobody() -> Test {
    on_ring(|ring| {
        let address = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
        block_on(ring, async {
            assert_eq!(kind(net::connect(ring, &socket(libc::AF_INET), address).await), Some(ErrorKind::ConnectionRefused));
            let other = net::connect(ring, &socket(libc::AF_INET), Address::Other(40)).await;
            assert_eq!(errno(other), Some(libc::EAFNOSUPPORT));
        });
        Ok(())
    })
}

/// A shutdown that does not wait leaves an accept and a connect with the kernel. Each ends then, as it owns no buffer of a caller: the task
/// that waits is woken and hears that the ring is closed, and the handle of the socket is let go. Also if nobody waited at that moment.
#[test]
fn an_accept_and_a_connect_end_when_the_ring_closed_before_the_kernel_was_done() -> Test {
    for how in [Lost::Awaited, Lost::Aside, Lost::AsideLater] {
        // Only a task that waits is there to be woken.
        let woken = how != Lost::Aside;
        let ring = gives_up()?;
        let listener = SharedFd::new(TcpListener::bind("127.0.0.1:0")?);
        let accept = net::accept(&ring, &listener, 0);
        let (was_woken, polled, mut accept) = after_the_end(ring, accept, how);
        let Poll::Ready(result) = polled else { panic!("an accept would wait for ever: {how:?}") };
        assert_eq!((was_woken, kind(result)), (woken, Some(ErrorKind::NotConnected)), "an accept: {how:?}");
        assert!(poll_once(&mut accept).is_pending(), "it ended");
        drop(accept);
        assert!(listener.try_into_owned().is_ok(), "the accept let its handle go: {how:?}");

        let ring = gives_up()?;
        let server = TcpListener::bind("127.0.0.1:0")?;
        let client = socket(libc::AF_INET);
        let connect = net::connect(&ring, &client, server.local_addr()?);
        // It can be done as soon as the kernel sees it: so the kernel refuses what the shutdown submits.
        faults::refuse(u32::MAX, libc::EAGAIN);
        let (was_woken, polled, connect) = after_the_end(ring, connect, how);
        faults::refuse(0, 0);
        let Poll::Ready(result) = polled else { panic!("a connect would wait for ever: {how:?}") };
        assert_eq!((was_woken, kind(result)), (woken, Some(ErrorKind::NotConnected)), "a connect: {how:?}");
        drop(connect);
        assert!(client.try_into_owned().is_ok(), "the connect let its handle go: {how:?}");
    }
    Ok(())
}

/// The control: a receive has the buffer of its caller, to which the kernel may still write. It is woken, never ends, and keeps its handle.
#[test]
fn a_receive_never_ends_when_the_ring_closed_before_the_kernel_was_done() -> Test {
    for how in [Lost::Awaited, Lost::Aside, Lost::AsideLater] {
        let ring = gives_up()?;
        let (_client, server) = connected()?;
        let receive = net::recv(&ring, &server, Vec::with_capacity(8), 0);
        let (was_woken, polled, mut receive) = after_the_end(ring, receive, how);
        assert_eq!((was_woken, polled.is_pending()), (how != Lost::Aside, true), "{how:?}");
        assert!(poll_once(&mut receive).is_pending());
        drop(receive);
        assert!(server.try_into_owned().is_err(), "what the kernel may use is kept: {how:?}");
    }
    Ok(())
}

#[test]
fn p12_a_connection_nobody_waits_for_is_closed() -> Test {
    on_ring(|ring| {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let mut client = TcpStream::connect(listener.local_addr()?)?;
        let accept = net::accept(ring, &SharedFd::new(listener), 0);
        ring.submit()?;
        drop(accept);
        ring.submit()?;
        client.set_read_timeout(Some(Duration::from_secs(5)))?;
        assert_eq!(client.read(&mut [0])?, 0, "closed by the ring, not left open");
        Ok(())
    })
}

#[test]
fn messages_carry_the_address_they_came_from() -> Test {
    on_ring(|ring| {
        block_on(ring, async {
            for local in ["127.0.0.1:0", "[::1]:0"] {
                let (a, b) = (UdpSocket::bind(local)?, UdpSocket::bind(local)?);
                let (from_a, from_b) = (a.local_addr()?, b.local_addr()?);
                let (a, b) = (SharedFd::new(a), SharedFd::new(b));
                assert_eq!(net::send_to(ring, &a, "a long message", from_b, 0).await.0?, 14);
                // More bytes than there is room for: only what fits is shown.
                let (result, buf) = net::recv_from(ring, &b, vec![0xAA; 6], libc::MSG_TRUNC).await;
                let (n, Address::Ip(from)) = result? else { panic!("not an IP address") };
                assert_eq!((n, from, &buf[..]), (14, from_a, &b"a long"[..]));
            }
            let name = |what: &str| UnixAddress::from_abstract_name(format!("gk-core-{}-{what}", std::process::id()));
            let (a, b) = (UnixDatagram::bind_addr(&name("a")?)?, UnixDatagram::bind_addr(&name("b")?)?);
            assert_eq!(net::send_to(ring, &SharedFd::new(a), "x", name("b")?, 0).await.0?, 1);
            let (_, Address::Unix(from)) = net::recv_from(ring, &SharedFd::new(b), vec![0; 8], 0).await.0? else { panic!("not Unix") };
            assert_eq!(from.as_abstract_name(), name("a")?.as_abstract_name(), "as long as it is, and no longer");
            // The kernel throws these away: the buffers must not show what was in memory before.
            let (mut client, server) = connected()?;
            client.write_all(b"abcdefgh")?;
            let old = || {
                let mut buf = vec![0xAA; 8];
                buf.clear();
                buf.into_slice_mut(..4)
            };
            let (result, buf) = net::recv_from(ring, &server, old()?, libc::MSG_TRUNC).await;
            assert_eq!((result?.0, buf.into_inner()), (4, vec![0; 4]));
            let (n, bufs) = net::recv_vectored(ring, &server, vec![old()?], libc::MSG_TRUNC).await;
            assert_eq!((n?, bufs.into_iter().map(Slice::into_inner).collect::<Vec<_>>()), (4, vec![vec![0; 4]]));
            let (a, b) = UnixDatagram::pair()?;
            a.send(b"x")?;
            let (result, buf) = net::recv_from(ring, &SharedFd::new(b), Vec::with_capacity(8), 0).await;
            assert!(matches!(result?, (1, Address::Other(0))), "no address");
            assert_eq!(buf, b"x");
            let refused = net::send_to(ring, &SharedFd::new(a), b"back".to_vec(), Address::Other(40), 0).await;
            assert_eq!((errno(refused.0), refused.1), (Some(libc::EAFNOSUPPORT), b"back".to_vec()));
            Test::Ok(())
        })
    })
}

#[test]
fn several_buffers_are_used_one_after_the_other() -> Test {
    on_ring(|ring| {
        block_on(ring, async {
            let (a, b) = UnixStream::pair()?;
            let (a, b) = (SharedFd::new(a), SharedFd::new(b));
            let (n, bufs) = net::send_vectored(ring, &a, vec![b"ab".to_vec(), Vec::new(), b"cdefg".to_vec()], 0).await;
            assert_eq!((n?, bufs), (7, vec![b"ab".to_vec(), Vec::new(), b"cdefg".to_vec()]));
            let room = |len| vec![0xAA; len];
            let (n, bufs) = net::recv_vectored(ring, &b, vec![room(3), room(3), room(3), room(3)], 0).await;
            assert_eq!((n?, bufs), (7, vec![b"abc".to_vec(), b"def".to_vec(), b"g".to_vec(), Vec::new()]));
            // More than the kernel takes at once: a short transfer.
            let many: Vec<Vec<u8>> = (0..1_500u32).map(|i| vec![i as u8]).collect();
            assert_eq!(net::send_vectored(ring, &a, many.clone(), 0).await.0?, 1_024);
            let (n, bufs) = net::recv_vectored(ring, &b, vec![room(1); 1_500], 0).await;
            assert_eq!(n?, 1_024);
            assert!(bufs[..1_024] == many[..1_024] && bufs[1_024..].iter().all(Vec::is_empty));
            assert_eq!(net::send_vectored(ring, &a, Vec::<Vec<u8>>::new(), 0).await.0?, 0);
            Test::Ok(())
        })
    })
}
