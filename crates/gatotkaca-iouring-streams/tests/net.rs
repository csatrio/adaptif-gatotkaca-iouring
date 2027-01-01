//! The sockets of `net`, where the ring makes a difference. That they do what those of the standard library do: `as_std.rs`.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    io::{self, ErrorKind, Read, Write},
    net::{Shutdown, SocketAddr},
    os::{
        fd::AsRawFd as _,
        linux::net::SocketAddrExt as _,
        unix::net::{SocketAddr as UnixAddress, UnixDatagram as StdDatagram},
    },
    pin::pin,
    task::Poll,
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::{
    buf::{IoBuf, IoBufMut},
    socket::SocketOptions,
};
use gatotkaca_iouring_core::ring::Handle;
use gatotkaca_iouring_scheduler::timers::timeout;
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler};
use gatotkaca_iouring_streams::{
    BytesMut, Pool,
    net::{TcpListener, TcpStream, UdpSocket, UnixDatagram, UnixListener, UnixStream},
};

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// `len` bytes that are different at each place, and with each `seed`.
fn pattern(seed: u32, len: usize) -> Vec<u8> {
    (0..len as u32).map(|i| (i.wrapping_mul(2_654_435_761) >> 24) as u8 ^ seed as u8).collect()
}

async fn tcp(ring: &Handle) -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind(ring, "127.0.0.1:0", &SocketOptions::new())?;
    let client = TcpStream::connect(ring, listener.local_addr()?, &SocketOptions::new()).await?;
    Ok((client, listener.accept().await?.0))
}

/// Both at once, on one task.
async fn both<A, B>(a: impl Future<Output = A>, b: impl Future<Output = B>) -> (A, B) {
    let (mut a, mut b) = (pin!(a), pin!(b));
    let (mut from_a, mut from_b) = (None, None);
    std::future::poll_fn(|cx| {
        if from_a.is_none() {
            from_a = match a.as_mut().poll(cx) {
                Poll::Ready(output) => Some(output),
                Poll::Pending => None,
            };
        }
        if from_b.is_none() {
            from_b = match b.as_mut().poll(cx) {
                Poll::Ready(output) => Some(output),
                Poll::Pending => None,
            };
        }
        match (from_a.take(), from_b.take()) {
            (Some(a), Some(b)) => Poll::Ready((a, b)),
            (a, b) => {
                (from_a, from_b) = (a, b);
                Poll::Pending
            }
        }
    })
    .await
}

/// Much in both directions at once: each write has to wait, and goes on where it stopped.
macro_rules! talk {
    ($one:expr, $other:expr) => {{
        let (one, other) = ($one, $other);
        let (there, back) = (pattern(1, 9_000_001), pattern(2, 7_000_003));
        let (writer, reader) = (one.clone(), other.clone());
        let send = async {
            let (written, _) = both(writer.write(there.clone()), async {
                let pieces: Vec<Vec<u8>> = back.chunks(6_007).map(<[u8]>::to_vec).collect();
                let written = other.write_vectored(pieces).await.0?;
                other.write_all(back[written..].to_vec()).await.0?;
                other.shutdown(Shutdown::Write)?;
                io::Result::Ok(())
            })
            .await;
            assert_eq!(written.0?, there.len(), "a write takes all");
            writer.shutdown(Shutdown::Write)
        };
        let receive = both(reader.read_to_end(Vec::new()), one.read_to_end(b"kept ".to_vec()));
        let (sent, ((read_there, came_there), (read_back, came_back))) = both(send, receive).await;
        sent?;
        assert!(read_there? == there.len() && came_there == there);
        assert!(read_back? == back.len() && came_back[..5] == *b"kept " && came_back[5..] == back);
        Test::Ok(())
    }};
}

#[test]
fn much_arrives_in_order_in_both_directions_at_once() -> Test {
    on_ring(|ring| {
        block_on(ring, async {
            let (one, other) = tcp(ring).await?;
            talk!(one, other)?;
            let (one, other) = UnixStream::pair(ring)?;
            talk!(one, other)
        })
    })
}

#[test]
fn a_time_limit_loses_no_byte() -> Test {
    on_ring(|ring| {
        block_on(ring, async {
            let (here, there) = tcp(ring).await?;
            here.set_read_timeout(Some(ms(1)))?;
            let content = pattern(3, 4_000);
            let (sent, mut peer) = (content.clone(), there.into_std().map_err(|_| Failure::missing("the only handle"))?);
            let thread = std::thread::spawn(move || {
                for (i, part) in sent.chunks(4).enumerate() {
                    peer.write_all(part)?;
                    // Around the time when the limit is over: Linux makes it a tick of 1 to 4 ms.
                    std::thread::sleep(Duration::from_micros(900 + 97 * (i as u64 % 37)));
                }
                io::Result::Ok(())
            });
            let (mut came, mut over) = (Vec::new(), 0);
            loop {
                match here.read(vec![0; 64]).await {
                    (Ok(0), _) => break,
                    (Ok(_), part) => came.extend(part),
                    (Err(error), _) if error.kind() == ErrorKind::WouldBlock => over += 1,
                    (Err(error), _) => return Err(error.into()),
                }
            }
            join(thread)??;
            assert!(came == content, "{} of {} bytes", came.len(), content.len());
            assert!(over > 50, "the limit was over {over} times");
            Test::Ok(())
        })
    })
}

#[test]
fn a_write_that_ran_out_of_time_tells_how_much_it_sent() -> Test {
    on_ring(|ring| {
        block_on(ring, async {
            let (here, there) = tcp(ring).await?;
            here.set_write_timeout(Some(ms(2)))?;
            let mut peer = there.into_std().map_err(|_| Failure::missing("the only handle"))?;
            let thread = std::thread::spawn(move || {
                let (mut came, mut buf) = (Vec::new(), vec![0; 300_000]);
                loop {
                    std::thread::sleep(ms(3));
                    match peer.read(&mut buf)? {
                        0 => return io::Result::Ok(came),
                        n => came.extend_from_slice(&buf[..n]),
                    }
                }
            });
            let content = pattern(4, 30_000_000);
            let (mut sent, mut parts, mut none) = (0, 0, 0);
            while sent < content.len() {
                match here.write(content[sent..].to_vec()).await.0 {
                    Ok(n) => (sent, parts) = (sent + n, parts + 1),
                    Err(error) if error.kind() == ErrorKind::WouldBlock => none += 1,
                    Err(error) => return Err(error.into()),
                }
            }
            here.shutdown(Shutdown::Write)?;
            assert!(join(thread)?? == content);
            assert!(parts > 3, "{parts} parts, {none} times nothing");
            Test::Ok(())
        })
    })
}

#[test]
fn a_message_that_waits_for_room_is_whole() -> Test {
    on_ring(|ring| {
        let name = |what: &str| UnixAddress::from_abstract_name(format!("gk-net-{}-{what}", std::process::id()));
        let to = name("full")?;
        block_on(ring, async {
            for connected in [false, true] {
                let receiver = StdDatagram::bind_addr(&to)?;
                let thread = std::thread::spawn(move || {
                    let (mut came, mut buf) = (Vec::new(), [0; 64]);
                    std::thread::sleep(ms(30));
                    loop {
                        match receiver.recv(&mut buf)? {
                            0 => return io::Result::Ok(came),
                            n => came.push(String::from_utf8_lossy(&buf[..n]).into_owned()),
                        }
                        if came.len() % 100 == 0 {
                            std::thread::sleep(ms(1));
                        }
                    }
                });
                // Several, so that it is the queue of the receiver that is full, not that of a sender.
                let senders = [UnixDatagram::unbound(ring)?, UnixDatagram::unbound(ring)?, UnixDatagram::unbound(ring)?];
                if connected {
                    senders.iter().try_for_each(|sender| sender.connect_addr(&to))?;
                }
                let mut sent = Vec::new();
                for i in 0..3_000 {
                    let (text, sender) = (format!("message {i}"), &senders[i % 3]);
                    let result = if connected {
                        sender.send(text.clone().into_bytes()).await.0
                    } else {
                        sender.send_to_addr(text.clone().into_bytes(), &to).await.0
                    };
                    assert_eq!(result?, text.len());
                    sent.push(text);
                }
                senders[0].send_to_addr("", &to).await.0?;
                assert!(join(thread)?? == sent, "connected: {connected}");
            }
            Test::Ok(())
        })
    })
}

#[test]
fn a_dropped_read_is_over_and_the_next_gets_what_comes() -> Test {
    on_ring(|ring| {
        block_on(ring, async {
            let (here, there) = tcp(ring).await?;
            for limit in [None, Some(ms(5_000))] {
                here.set_read_timeout(limit)?;
                {
                    let mut read = pin!(here.read(vec![0; 8]));
                    assert!(std::future::poll_fn(|cx| Poll::Ready(read.as_mut().poll(cx))).await.is_pending());
                    ring.submit()?;
                }
                ring.submit()?;
                there.write_all("later").await.0?;
                assert_eq!(here.read(vec![0; 8]).await.1, b"later");
            }
            // The last handle is the one that a dropped read keeps until it is cancelled.
            {
                let mut read = pin!(here.read(vec![0; 8]));
                assert!(std::future::poll_fn(|cx| Poll::Ready(read.as_mut().poll(cx))).await.is_pending());
            }
            drop(here);
            assert_eq!(there.read(vec![0; 8]).await.0?, 0, "closed");
            Test::Ok(())
        })
    })
}

#[test]
fn a_socket_goes_back_to_the_standard_library_with_its_last_handle() -> Test {
    on_ring(|ring| {
        block_on(ring, async {
            let (here, there) = tcp(ring).await?;
            let again = here.clone();
            let here = here.into_std().err().ok_or_else(|| Failure::missing("the refusal"))?;
            drop(again);
            here.set_read_timeout(Some(ms(20)))?;
            let mut std = here.into_std().map_err(|_| Failure::missing("the only handle"))?;
            there.write_all("ab").await.0?;
            std.read_exact(&mut [0; 2])?;
            // What was set there is known here.
            let here = TcpStream::from_std(ring, std)?;
            let (start, nothing) = (Instant::now(), here.read(vec![0; 8]).await.0);
            assert_eq!(kind(nothing), Some(ErrorKind::WouldBlock));
            assert!(start.elapsed() >= ms(15));
            here.set_read_timeout(None)?;
            here.set_nonblocking(true)?;
            let here = TcpStream::from_std(ring, here.into_std().map_err(|_| Failure::missing("the only handle"))?)?;
            assert_eq!(kind(here.read(vec![0; 8]).await.0), Some(ErrorKind::WouldBlock));
            let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
            listener.set_nonblocking(true)?;
            assert_eq!(kind(TcpListener::from_std(ring, listener)?.accept().await), Some(ErrorKind::WouldBlock));
            Test::Ok(())
        })
    })
}

#[test]
fn connections_come_one_after_the_other() -> Test {
    on_ring(|ring| {
        block_on(ring, async {
            let place = UnixAddress::from_abstract_name(format!("gk-net-{}-incoming", std::process::id()))?;
            let (tcp, unix) = (
                TcpListener::bind(ring, "127.0.0.1:0", &SocketOptions::new())?,
                UnixListener::bind_addr(ring, &place, &SocketOptions::new())?,
            );
            let (mut from_tcp, mut from_unix) = (tcp.incoming(), unix.incoming());
            let options = SocketOptions::new();
            for i in 0..3u8 {
                let client = TcpStream::connect(ring, tcp.local_addr()?, &options);
                let (client, server) = both(client, from_tcp.next()).await;
                client?.write_all(vec![i]).await.0?;
                assert_eq!(server.ok_or_else(|| Failure::missing("the connection"))??.read(vec![0; 8]).await.1, [i]);
                let client = UnixStream::connect_addr(ring, &place, &options);
                let (client, server) = both(client, from_unix.next()).await;
                client?.write_all(vec![i]).await.0?;
                assert_eq!(server.ok_or_else(|| Failure::missing("the connection"))??.read(vec![0; 8]).await.1, [i]);
            }
            Test::Ok(())
        })
    })
}

#[test]
fn a_pool_takes_each_of_them_as_a_stream() -> Test {
    on_ring(|ring| {
        let pool = Pool::new(ring, 1)?;
        block_on(ring, async {
            let (here, there) = tcp(ring).await?;
            let content = pattern(5, 1_000_000);
            let mut came = BytesMut::new();
            let sent = async {
                there.write_all(content.clone()).await.0?;
                there.shutdown(Shutdown::Write)
            };
            let task = pool.recv(&here).for_each(async |chunk| {
                came.extend_from_slice(chunk);
                io::Result::Ok(())
            });
            let (sent, received) = both(sent, task).await;
            sent.and(received)?;
            assert!(came == content);
            let (here, there) = UnixStream::pair(ring)?;
            there.write_all("unix").await.0?;
            assert_eq!(pool.recv(&here).next().await?.as_deref(), Some(&BytesMut::from("unix")));
            let (here, there) = (
                UdpSocket::bind(ring, "127.0.0.1:0", &SocketOptions::new())?,
                UdpSocket::bind(ring, "127.0.0.1:0", &SocketOptions::new())?,
            );
            let mut messages = pool.recv(&here);
            for text in ["one", "two"] {
                there.send_to(text, here.local_addr()?).await.0?;
                assert_eq!(messages.next().await?.as_deref(), Some(&BytesMut::from(text)));
            }
            Test::Ok(())
        })
    })
}

#[test]
fn a_part_of_a_buffer_is_filled_and_sent() -> Test {
    on_ring(|ring| {
        block_on(ring, async {
            let (here, there) = tcp(ring).await?;
            there.write_all("0123456789".into_slice(2..8)?).await.0?;
            let (result, part) = here.read_exact(BytesMut::with_capacity(64).into_slice_mut(..4)?).await;
            result?;
            assert_eq!(part.into_inner(), "2345");
            let mut buf = BytesMut::from("behind ");
            buf.reserve(8);
            let (n, buf) = here.read(buf.into_spare()).await;
            assert_eq!((n?, buf.into_inner()), (2, BytesMut::from("behind 67")));
            // No room, and nothing to do.
            here.read_exact(Vec::<u8>::new()).await.0?;
            here.write_all("").await.0?;
            Test::Ok(())
        })
    })
}

#[test]
fn a_limit_ends_also_what_waits_for_a_slot() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(2).completions(4), ())?;
    block_on(&ring, async {
        let (here, there) = tcp(&ring).await?;
        let idle = [here.clone(), here.clone(), here.clone()];
        let mut reads: Vec<_> = idle.iter().map(|socket| Box::pin(socket.read(vec![0; 1]))).collect();
        std::future::poll_fn(|cx| {
            for read in &mut reads {
                assert!(read.as_mut().poll(cx).is_pending());
            }
            Poll::Ready(())
        })
        .await;
        // No slot is left: the last one is for the timers.
        let there = there.into_std().map_err(|_| Failure::missing("the only handle"))?;
        let (peer, limited) = (there.try_clone()?, TcpStream::from_std(&ring, there)?);
        limited.set_read_timeout(Some(ms(20)))?;
        let start = Instant::now();
        assert_eq!(kind(limited.read(vec![0; 1]).await.0), Some(ErrorKind::WouldBlock));
        assert!(start.elapsed() < ms(2_000));
        // Nothing of it is left behind. Written past the ring, as its slots are all in use.
        io::Write::write_all(&mut &peer, b"abc")?;
        for read in reads {
            assert_eq!(read.await.0?, 1);
        }
        Test::Ok(())
    })
}

#[test]
fn a_closed_ring_refuses_and_hands_the_buffer_back() -> Test {
    let ring = Scheduler::new(8)?;
    let (here, _there) = UnixStream::pair(&ring)?;
    let (udp, handle): (_, Handle) = (UdpSocket::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?, (*ring).clone());
    here.set_read_timeout(Some(ms(50)))?;
    let to: SocketAddr = udp.local_addr()?;
    drop(ring);
    let other = Scheduler::new(8)?;
    block_on(&other, async {
        let (result, buf) = here.read(b"mine".to_vec()).await;
        assert_eq!((kind(result), buf), (Some(ErrorKind::NotConnected), b"mine".to_vec()));
        let (result, buf) = udp.send_to(b"mine".to_vec(), to).await;
        assert_eq!((kind(result), buf), (Some(ErrorKind::NotConnected), b"mine".to_vec()));
        assert_eq!(kind(TcpStream::connect(&handle, to, &SocketOptions::new()).await), Some(ErrorKind::NotConnected));
        Test::Ok(())
    })
}

/// Run `future`, which waits for good if a limit is not kept.
fn in_time<F: Future>(ring: &Scheduler, future: F) -> Test<F::Output> {
    let (start, mut future) = (Instant::now(), pin!(future));
    while start.elapsed() < ms(5_000) {
        if let Poll::Ready(output) = poll_once(&mut future.as_mut()) {
            return Ok(output);
        }
        ring.park_timeout(ms(5))?;
    }
    Err(Failure::missing("the end"))
}

#[test]
fn a_limit_counts_from_the_call_also_while_there_is_no_slot() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(4).completions(4), ())?;
    let (here, _there) = UnixStream::pair(&ring)?;
    here.set_read_timeout(Some(ms(200)))?;
    let mut all_slots: Vec<_> = (0..3).map(|_| ring.start(Hour::new())).collect();
    for hour in &mut all_slots {
        assert!(poll_once(hour).is_pending());
    }
    let (start, mut read) = (Instant::now(), Box::pin(here.read(vec![0; 4])));
    assert!(poll_once(&mut read).is_pending());
    while start.elapsed() < ms(150) {
        ring.park_timeout(ms(10))?;
        assert!(poll_once(&mut read).is_pending());
    }
    // Nor does it need one to be over.
    assert_eq!(kind(in_time(&ring, read)?.0), Some(ErrorKind::WouldBlock));
    assert!(all_slots.iter_mut().all(|hour| poll_once(hour).is_pending()));
    // From when there was a slot it would be 350.
    assert!((ms(195)..ms(320)).contains(&start.elapsed()), "{:?}", start.elapsed());
    Ok(())
}

/// Linux hands the limits of a TCP listener on to its connections, and `accept` of the standard library keeps to them.
#[test]
fn the_limits_of_a_listener_hold_for_it_and_its_connections() -> Test {
    on_ring(|ring| {
        let place = UnixAddress::from_abstract_name(format!("gk-net-{}-limits", std::process::id()))?;
        let (tcp, unix) = (std::net::TcpListener::bind("127.0.0.1:0")?, std::os::unix::net::UnixListener::bind_addr(&place)?);
        for fd in [tcp.as_raw_fd(), unix.as_raw_fd()] {
            for (option, millis) in [(libc::SO_RCVTIMEO, 40), (libc::SO_SNDTIMEO, 80)] {
                let time = libc::timeval { tv_sec: 0, tv_usec: millis * 1_000 };
                // SAFETY: an open socket, and a time with its size.
                let set = unsafe { libc::setsockopt(fd, libc::SOL_SOCKET, option, (&raw const time).cast(), size_of_val(&time) as u32) };
                assert_eq!(set, 0);
            }
        }
        let (tcp, unix) = (TcpListener::from_std(ring, tcp)?, UnixListener::from_std(ring, unix)?);
        in_time(ring, async {
            let start = Instant::now();
            assert_eq!(kind(tcp.accept().await.map(drop)), Some(ErrorKind::WouldBlock));
            assert_eq!(kind(unix.accept().await.map(drop)), Some(ErrorKind::WouldBlock));
            assert!((ms(75)..ms(2_000)).contains(&start.elapsed()), "{:?}", start.elapsed());
            for waits in [true, false] {
                // The other way to accept, which the standard library does.
                tcp.set_nonblocking(!waits)?;
                let client = TcpStream::connect(ring, tcp.local_addr()?, &SocketOptions::new()).await?;
                let (server, _) = tcp.accept().await?;
                assert_eq!((server.read_timeout()?, client.read_timeout()?), (Some(ms(40)), None));
                let start = Instant::now();
                assert_eq!(kind(server.read(vec![0; 1]).await.0), Some(ErrorKind::WouldBlock));
                assert!((ms(35)..ms(2_000)).contains(&start.elapsed()), "{:?}", start.elapsed());
                // Nobody reads: the limit for a send.
                assert!(server.write(vec![0; 30_000_000]).await.0? < 30_000_000);
            }
            Test::Ok(())
        })?
    })
}

/// As with the standard library: there is nothing to wait for, whatever comes or not.
#[test]
fn vectored_calls_without_room_or_bytes_are_over_at_once() -> Test {
    on_ring(|ring| {
        let (one, _other) = UnixStream::pair(ring)?;
        one.shutdown(Shutdown::Write)?;
        // The kernel looks at 1024 buffers. Those behind them are emptied too, as after every read.
        let mut bufs = vec![Vec::new(); 1024];
        bufs.push(b"old".to_vec());
        let (result, bufs) = block_on(ring, timeout(&**ring, ms(2000), one.read_vectored(bufs)))?;
        assert_eq!((result?, bufs.len(), bufs.concat().len()), (0, 1025, 0));
        let (result, _) = block_on(ring, timeout(&**ring, ms(2000), one.write_vectored(vec![Vec::new(); 3])))?;
        assert_eq!(result?, 0);
        Ok(())
    })
}
