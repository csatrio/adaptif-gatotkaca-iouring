//! Sockets on a real ring: rows P50 to P53 of docs/PARITY.md.
#![cfg(all(feature = "net", not(miri)))] // io_uring is a system call miri does not know.

mod common;

use std::{
    io::{self, ErrorKind, Read as _, Write as _},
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
