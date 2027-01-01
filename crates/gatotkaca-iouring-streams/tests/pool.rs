//! `Pool` and its streams against the real kernel.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    collections::HashSet,
    io::{self, ErrorKind, PipeWriter, Read, Write},
    net::UdpSocket as Std,
    os::{
        fd::OwnedFd,
        linux::net::SocketAddrExt,
        unix::net::{SocketAddr as UnixAddress, UnixDatagram as StdUnix, UnixStream},
    },
    pin::pin,
    task::Poll,
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::socket::SocketOptions;
use gatotkaca_iouring_core::ring::SharedFd;
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler, SqPoll, TaskRun};
use gatotkaca_iouring_streams::{
    MESSAGE_HEAD, Pool, Receiver,
    net::{UdpSocket, UnixDatagram},
};

fn settings(buffers: u16, size: u32) -> GkRingBuilder {
    GkRingBuilder::new().entries(16).pool_buffers(buffers).pool_buffer_size(size)
}

fn build(settings: &GkRingBuilder) -> io::Result<Scheduler> {
    Scheduler::build(settings, ())
}

fn source() -> io::Result<(SharedFd, PipeWriter)> {
    let (reader, writer) = pipe()?;
    Ok((SharedFd::new(OwnedFd::from(reader)), writer))
}

fn sockets() -> io::Result<(SharedFd, UnixStream)> {
    let (here, there) = UnixStream::pair()?;
    Ok((SharedFd::new(here), there))
}

async fn text(chunks: &mut Receiver<SharedFd>) -> io::Result<Option<String>> {
    Ok(chunks.next().await?.map(|chunk| String::from_utf8_lossy(chunk).into_owned()))
}

/// Drive `ring` for a moment, for what comes by itself.
fn settle(ring: &Scheduler) -> io::Result<()> {
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(10) {
        ring.park_timeout(Duration::from_millis(2))?;
    }
    Ok(())
}

#[test]
fn a_pipe_and_a_socket_bring_chunks_until_their_end() -> Test {
    on_ring(|ring| {
        let pool = Pool::new(ring, 1)?;
        let ((pipe, mut to_pipe), (socket, mut to_socket)) = (source()?, sockets()?);
        let (mut from_pipe, mut from_socket) = (pool.read(&pipe), pool.recv(&socket));
        block_on(ring, async {
            for word in ["one", "two", "three"] {
                to_pipe.write_all(word.as_bytes())?;
                to_socket.write_all(word.as_bytes())?;
                assert_eq!(text(&mut from_pipe).await?.as_deref(), Some(word));
                assert_eq!(text(&mut from_socket).await?.as_deref(), Some(word));
            }
            to_pipe.write_all(b"last")?;
            to_socket.write_all(b"last")?;
            drop((to_pipe, to_socket));
            for chunks in [&mut from_pipe, &mut from_socket] {
                assert_eq!(text(chunks).await?.as_deref(), Some("last"));
                assert_eq!(text(chunks).await?, None);
                assert!(matches!(poll_once(&mut pin!(chunks.next())), Poll::Ready(Ok(None))), "it stays at its end, without another read");
            }
            Test::Ok(())
        })
    })
}

#[test]
fn a_file_with_an_end_is_refused() -> Test {
    on_ring(|ring| {
        let file = SharedFd::new(std::fs::File::open("Cargo.toml")?);
        let mut chunks = Pool::new(ring, 1)?.read(&file);
        for _ in 0..2 {
            assert_eq!(errno(block_on(ring, chunks.next()).map(drop)), Some(libc::EBADFD));
        }
        Ok(())
    })
}

#[test]
fn a_flood_comes_in_order_through_two_buffers() -> Test {
    let ring = build(&settings(2, 64))?;
    let pool = Pool::new(&ring, 0)?;
    let content: Vec<u8> = (0..200_000u32).map(|i| (i ^ i >> 8) as u8).collect();
    for socket in [false, true] {
        let (chunks, writer): (_, Box<dyn Write + Send>) = if socket {
            let (here, there) = sockets()?;
            (pool.recv(&here), Box::new(there))
        } else {
            let (here, there) = source()?;
            (pool.read(&here), Box::new(there))
        };
        let (sent, mut writer) = (content.clone(), writer);
        let thread = std::thread::spawn(move || writer.write_all(&sent));
        let (mut got, mut kept, mut places) = (Vec::new(), Vec::new(), HashSet::new());
        let task = chunks.for_each(async |chunk| {
            got.extend_from_slice(chunk);
            places.insert(chunk.as_ptr());
            if got.len() % 7 == 0 {
                kept.push((got.len(), chunk.split()));
            }
            io::Result::Ok(())
        });
        block_on(&ring, task)?;
        join(thread)??;
        assert!(got == content, "{} bytes", got.len());
        assert!(kept.iter().all(|(end, chunk)| chunk == &content[end - chunk.len()..*end]), "nothing was written over them");
    }
    Ok(())
}

#[test]
fn a_stream_goes_on_while_another_holds_every_buffer() -> Test {
    let ring = build(&settings(2, 4))?;
    let pool = Pool::new(&ring, 0)?;
    let ((greedy, mut to_greedy), (other, mut to_other)) = (source()?, source()?);
    let (mut greedy, mut other) = (pool.read(&greedy), pool.read(&other));
    assert!(poll_once(&mut pin!(greedy.next())).is_pending());
    to_greedy.write_all(b"aaaabbbbccccdd")?;
    settle(&ring)?;
    // Nobody takes what `greedy` has.
    block_on(&ring, async {
        for word in ["1", "2", "3", "4", "5"] {
            to_other.write_all(word.as_bytes())?;
            assert_eq!(text(&mut other).await?.as_deref(), Some(word));
        }
        for word in ["aaaa", "bbbb", "cccc", "dd"] {
            assert_eq!(text(&mut greedy).await?.as_deref(), Some(word));
        }
        Test::Ok(())
    })
}

#[test]
fn the_memory_goes_round() -> Test {
    let ring = build(&settings(4, 64))?;
    let (file, mut writer) = source()?;
    let mut chunks = Pool::new(&ring, 0)?.read(&file);
    let mut places = HashSet::new();
    block_on(&ring, async {
        for _ in 0..100 {
            writer.write_all(b"x")?;
            places.insert(chunks.next().await?.map(|chunk| chunk.as_ptr()));
        }
        assert_eq!(places.len(), 4);
        Test::Ok(())
    })
}

#[test]
fn a_call_that_is_dropped_loses_nothing() -> Test {
    let ring = build(&settings(1, 4))?;
    let (file, mut writer) = source()?;
    let mut chunks = Pool::new(&ring, 0)?.read(&file);
    let mut got = String::new();
    for round in 0..50 {
        // More than there are buffers, so that ordinary reads take part.
        writer.write_all(b"abcdefghij")?;
        for _ in 0..round % 4 {
            if let Poll::Ready(chunk) = poll_once(&mut pin!(text(&mut chunks))) {
                got.extend(chunk?);
            }
            ring.submit()?;
        }
    }
    drop(writer);
    block_on(&ring, async {
        while let Some(chunk) = text(&mut chunks).await? {
            got += &chunk;
        }
        Test::Ok(())
    })?;
    assert_eq!(got, "abcdefghij".repeat(50));
    Ok(())
}

/// Whether the file of `writer`, which was dropped here, is closed: the ring let go of what was in flight on it.
fn is_let_go(ring: &Scheduler, mut writer: UnixStream) -> Test<bool> {
    settle(ring)?;
    writer.set_nonblocking(true)?;
    Ok(matches!(writer.read(&mut [0]), Ok(0)))
}

#[test]
fn a_dropped_stream_ends_and_its_buffers_come_back() -> Test {
    let ring = build(&settings(2, 4))?;
    let pool = Pool::new(&ring, 0)?;
    // More often than there are buffers.
    for round in 0..10 {
        let (file, mut writer) = sockets()?;
        let mut chunks = pool.recv(&file);
        drop(file);
        assert!(poll_once(&mut pin!(chunks.next())).is_pending());
        writer.write_all(b"aaaabb")?;
        if round % 2 == 0 {
            settle(&ring)?;
        }
        if round % 3 == 0 {
            assert_eq!(block_on(&ring, text(&mut chunks))?.as_deref(), Some("aaaa"));
        }
        drop(chunks);
        // The end of a stream with unread bytes is an error for its peer, which is an end too.
        assert!(is_let_go(&ring, writer.try_clone()?)? || writer.write(b"x").is_err(), "round {round}");
    }
    // Both buffers are there: two chunks without a read of its own, which this would have to drive the ring for.
    let (file, mut writer) = sockets()?;
    let mut chunks = pool.recv(&file);
    assert!(poll_once(&mut pin!(chunks.next())).is_pending());
    writer.write_all(b"aaaabbbbcc")?;
    settle(&ring)?;
    assert!(matches!(poll_once(&mut pin!(text(&mut chunks))), Poll::Ready(Ok(Some(word))) if word == "aaaa"));
    assert!(matches!(poll_once(&mut pin!(text(&mut chunks))), Poll::Ready(Ok(Some(word))) if word == "bbbb"));
    Ok(())
}

#[test]
fn a_stream_dropped_while_the_queue_is_full_ends_all_the_same() -> Test {
    let ring = build(&settings(2, 4).entries(1).full_queue_submits(0))?;
    let pool = Pool::new(&ring, 0)?;
    let (file, writer) = sockets()?;
    let mut chunks = pool.recv(&file);
    drop(file);
    assert!(poll_once(&mut pin!(chunks.next())).is_pending());
    ring.submit()?;
    let full = ring.start(Nop);
    drop(chunks);
    block_on(&ring, full)?;
    settle(&ring)?;
    assert!(is_let_go(&ring, writer)?);
    Ok(())
}

#[test]
fn a_stream_that_finds_no_slot_waits_for_one() -> Test {
    let ring = build(&settings(2, 4).entries(2).completions(2))?;
    let pool = Pool::new(&ring, 0)?;
    let (file, mut writer) = source()?;
    let mut chunks = pool.read(&file);
    let hours = [ring.start(Hour::new()), ring.start(Hour::new())];
    writer.write_all(b"word")?;
    assert!(poll_once(&mut pin!(chunks.next())).is_pending());
    settle(&ring)?;
    assert!(poll_once(&mut pin!(chunks.next())).is_pending(), "every slot is in use");
    drop(hours);
    assert_eq!(block_on(&ring, text(&mut chunks))?.as_deref(), Some("word"));
    Ok(())
}

#[test]
fn the_group_lives_as_long_as_a_stream() -> Test {
    on_ring(|ring| {
        let pool = Pool::new(ring, 5)?;
        assert_eq!(errno(Pool::new(ring, 5)), Some(libc::EEXIST));
        let (file, mut writer) = source()?;
        let mut chunks = pool.read(&file);
        drop(pool);
        writer.write_all(b"word")?;
        assert_eq!(block_on(ring, text(&mut chunks))?.as_deref(), Some("word"));
        assert_eq!(errno(Pool::new(ring, 5)), Some(libc::EEXIST));
        drop(chunks);
        settle(ring)?;
        Pool::new(ring, 5)?;
        Ok(())
    })
}

#[test]
fn a_stream_outlives_its_ring() -> Test {
    let ring = build(&settings(2, 4))?;
    let pool = Pool::new(&ring, 0)?;
    let ((file, mut writer), (idle, _writer)) = (source()?, source()?);
    let (mut chunks, mut idle) = (pool.read(&file), pool.read(&idle));
    assert!(poll_once(&mut pin!(chunks.next())).is_pending() && poll_once(&mut pin!(idle.next())).is_pending());
    writer.write_all(b"word")?;
    settle(&ring)?;
    let start = Instant::now();
    drop(ring);
    assert!(start.elapsed() < Duration::from_secs(1), "the shutdown cancels a multishot entry");
    // What came is still there.
    assert!(matches!(poll_once(&mut pin!(text(&mut chunks))), Poll::Ready(Ok(Some(word))) if word == "word"));
    for chunks in [&mut chunks, &mut idle] {
        // The end of the entry, and then the ring is gone.
        let mut kinds = Vec::new();
        for _ in 0..2 {
            let Poll::Ready(result) = poll_once(&mut pin!(chunks.next())) else { panic!("it would wait for ever") };
            kinds.push(kind(result.map(drop)));
        }
        assert_eq!(kinds[1], Some(ErrorKind::NotConnected), "{kinds:?}");
    }
    // Another ring has groups of its own.
    let other = build(&settings(2, 4))?;
    Pool::new(&other, 0)?;
    drop(pool);
    Ok(())
}

/// Then nothing tells of the end of the entry. A call would wait for it for ever.
#[test]
fn after_a_shutdown_that_did_not_wait_a_stream_says_that_the_ring_is_closed() -> Test {
    let ring = build(&settings(2, 4).shutdown_wait(Duration::ZERO))?;
    let pool = Pool::new(&ring, 0)?;
    let (file, _writer) = source()?;
    let mut chunks = pool.read(&file);
    assert!(poll_once(&mut pin!(chunks.next())).is_pending());
    settle(&ring)?;
    drop(ring);
    for _ in 0..2 {
        let Poll::Ready(result) = poll_once(&mut pin!(chunks.next())) else { panic!("it would wait for ever") };
        assert_eq!(kind(result.map(drop)), Some(ErrorKind::NotConnected));
    }
    Ok(())
}

#[test]
fn with_a_thread_of_the_kernel_each_chunk_is_a_read_of_its_own() -> Test {
    let ring = build(&settings(4, 64).sq_poll(SqPoll::On { idle: Duration::from_millis(1) }))?;
    let pool = Pool::new(&ring, 0)?;
    for socket in [false, true] {
        let (mut chunks, mut writer): (_, Box<dyn Write>) = if socket {
            let (here, there) = sockets()?;
            (pool.recv(&here), Box::new(there))
        } else {
            let (here, there) = source()?;
            (pool.read(&here), Box::new(there))
        };
        let mut places = HashSet::new();
        for _ in 0..5 {
            writer.write_all(b"word")?;
            settle(&ring)?;
            // Nothing was in flight that would have taken it.
            assert!(poll_once(&mut pin!(chunks.next())).is_pending());
            let place = block_on(&ring, async { chunks.next().await.map(|chunk| chunk.map(|chunk| (chunk.len(), chunk.as_ptr()))) })?;
            let (len, place) = place.ok_or_else(|| Failure::missing("a chunk"))?;
            assert_eq!(len, 4);
            places.insert(place);
        }
        assert_eq!(places.len(), 1, "the same memory each time");
        drop(writer);
        assert_eq!(block_on(&ring, text(&mut chunks))?, None);
    }
    Ok(())
}

/// Write `parts` to a stream, one before each time that the ring is driven, the end right behind the last. True if the end is seen.
fn ends_after(buffers: u16, parts: &[usize], task_run: TaskRun, closes: bool) -> Test<bool> {
    let ring = build(&settings(buffers, 100).pool_ready(buffers).task_run(task_run))?;
    let pool = Pool::new(&ring, 1)?;
    let (here, mut there) = sockets()?;
    let (mut chunks, mut came, mut quiet) = (pool.recv(&here), 0, Instant::now());
    // Take what is there. True at the end.
    let mut take = |came: &mut usize| -> io::Result<bool> {
        while let Poll::Ready(chunk) = poll_once(&mut pin!(chunks.next())) {
            match chunk? {
                Some(chunk) => *came += chunk.len(),
                None => return Ok(true),
            }
        }
        Ok(false)
    };
    let (last, before) = parts.split_last().ok_or_else(|| Failure::missing("a part"))?;
    for part in before {
        there.write_all(&vec![1; *part])?;
        ring.submit()?;
        assert!(!take(&mut came)?);
    }
    there.write_all(&vec![1; *last])?;
    let _open = if closes {
        drop(there);
        None
    } else {
        there.shutdown(std::net::Shutdown::Write)?;
        Some(there)
    };
    while quiet.elapsed() < Duration::from_millis(500) {
        let before = came;
        if take(&mut came)? {
            assert_eq!(came, parts.iter().sum::<usize>());
            return Ok(true);
        }
        ring.park_timeout(Duration::from_millis(100))?;
        if came > before {
            quiet = Instant::now();
        }
    }
    Ok(false)
}

/// The kernel counts how often it received in a row, also over many bursts, and after 32 times it can pass over the end.
#[test]
fn the_end_right_behind_much_data_is_seen() -> Test {
    for task_run in [TaskRun::Deferred, TaskRun::Cooperative, TaskRun::Immediate] {
        for closes in [false, true] {
            // At once, before the receive is started, and the numbers around the one where it goes wrong.
            for much in [3_201, 3_300, 3_301, 3_399, 3_401, 6_601, 10_000] {
                assert!(ends_after(128, &[much], task_run, closes)?, "{much} at once, {task_run:?}, closes: {closes}");
            }
            // In bursts, with few buffers.
            for bursts in (8..14).chain(19..27) {
                for tail in [1, 150, 450, 750] {
                    let parts = [vec![400; bursts], vec![tail]].concat();
                    assert!(ends_after(8, &parts, task_run, closes)?, "{bursts} bursts and {tail}, {task_run:?}, closes: {closes}");
                }
            }
        }
    }
    Ok(())
}

const HEAD: u32 = MESSAGE_HEAD as u32;

#[test]
fn each_message_comes_with_its_sender_and_an_empty_one_is_no_end() -> Test {
    for settings in [
        settings(64, HEAD + 10),
        // Too few buffers, or no multishot at all: ordinary receives do the same.
        settings(1, HEAD + 10),
        settings(64, HEAD + 10).sq_poll(SqPoll::On { idle: Duration::from_millis(1) }),
        settings(64, HEAD + 10).completions(16),
        settings(64, HEAD + 10).task_run(TaskRun::Immediate),
    ] {
        for local in ["127.0.0.1:0", "[::1]:0"] {
            let ring = build(&settings)?;
            let pool = Pool::new(&ring, 0)?;
            let server = UdpSocket::bind(&ring, local, &SocketOptions::new())?;
            let senders = [Std::bind(local)?, Std::bind(local)?];
            let mut messages = pool.recv_from(&server)?;
            block_on(&ring, async {
                // At once, and then one after the other.
                for alone in [false, true] {
                    // More than the kernel receives in a row.
                    let sent: Vec<_> = (0..100usize).map(|n| (n % 3 % 2, format!("{n}").repeat(n % 9))).collect();
                    if !alone {
                        for (who, text) in &sent {
                            senders[*who].send_to(text.as_bytes(), server.local_addr()?)?;
                        }
                    }
                    for (who, text) in &sent {
                        if alone {
                            senders[*who].send_to(text.as_bytes(), server.local_addr()?)?;
                        }
                        let (message, from) = messages.next().await?;
                        // Cut to the room that is left.
                        assert_eq!(message, &text.as_bytes()[..text.len().min(10)], "{settings:?}");
                        assert_eq!(from, senders[*who].local_addr()?);
                    }
                }
                Test::Ok(())
            })?;
        }
    }
    Ok(())
}

#[test]
fn a_server_answers_whom_a_message_is_from() -> Test {
    on_ring(|ring| {
        let pool = Pool::new(ring, 1)?;
        let (server, client) =
            (UdpSocket::bind(ring, "127.0.0.1:0", &SocketOptions::new())?, UdpSocket::bind(ring, "127.0.0.1:0", &SocketOptions::new())?);
        client.connect(server.local_addr()?)?;
        let answers = server.clone();
        let serve = pool.recv_from(&server)?.for_each(async |message, from| {
            if message.is_empty() {
                return Err(io::Error::from(ErrorKind::Interrupted));
            }
            answers.send_to(message.split(), from).await.0.map(drop)
        });
        let mut serve = pin!(serve);
        assert!(poll_once(&mut serve).is_pending());
        block_on(ring, async {
            for text in ["one", "two", "three"] {
                client.send(text).await.0?;
                let mut answer = pin!(client.recv(Vec::with_capacity(10)));
                let (result, bytes) = std::future::poll_fn(|cx| {
                    assert!(serve.as_mut().poll(cx).is_pending());
                    answer.as_mut().poll(cx)
                })
                .await;
                assert_eq!((result?, &bytes[..]), (text.len(), text.as_bytes()));
            }
            client.send("").await.0?;
            assert_eq!(kind(serve.await), Some(ErrorKind::Interrupted), "an error of the handler ends it");
            Test::Ok(())
        })
    })
}

#[test]
fn unix_messages_come_with_the_name_of_their_sender() -> Test {
    on_ring(|ring| {
        let name = |what: &str| UnixAddress::from_abstract_name(format!("gk-pool-{}-{what}", std::process::id()));
        // The longest there is, and a shorter one.
        let long = name(&"x".repeat(107 - format!("gk-pool-{}-", std::process::id()).len()))?;
        let server = UnixDatagram::bind_addr(ring, &name("server")?, &SocketOptions::new())?;
        let short = name("client")?;
        let (named, other, unnamed) = (StdUnix::bind_addr(&long)?, StdUnix::bind_addr(&short)?, StdUnix::unbound()?);
        let mut messages = Pool::new(ring, 1)?.recv_from(&server)?;
        block_on(ring, async {
            for round in 0..40u8 {
                let (named, address) = if round % 2 == 0 { (&named, &long) } else { (&other, &short) };
                named.send_to_addr(&[round], &name("server")?)?;
                unnamed.send_to_addr(&[], &name("server")?)?;
                let (message, from) = messages.next().await?;
                assert_eq!((&message[..], from.as_abstract_name()), (&[round][..], address.as_abstract_name()));
                let (message, from) = messages.next().await?;
                assert!(message.is_empty() && from.is_unnamed());
            }
            Test::Ok(())
        })
    })
}

#[test]
fn messages_use_the_same_memory_again_unless_it_is_kept() -> Test {
    let ring = build(&settings(4, HEAD + 100))?;
    let server = UdpSocket::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
    let client = Std::bind("127.0.0.1:0")?;
    let mut messages = Pool::new(&ring, 0)?.recv_from(&server)?;
    let (mut places, mut kept) = (HashSet::new(), Vec::new());
    block_on(&ring, async {
        for round in 0..200u8 {
            client.send_to(&[round; 100], server.local_addr()?)?;
            let message = messages.next().await?.0;
            assert_eq!(message, &[round; 100][..]);
            if round < 100 {
                places.insert(message.as_ptr());
            } else if round % 9 == 0 {
                kept.push((round, message.split()));
            }
        }
        Test::Ok(())
    })?;
    assert!(places.len() <= 4, "{}", places.len());
    assert!(kept.iter().all(|(round, message)| message == &[*round; 100][..]));
    Ok(())
}

#[test]
fn a_call_for_a_message_that_is_dropped_loses_none() -> Test {
    for buffers in [1, 8] {
        let ring = build(&settings(buffers, HEAD + 10))?;
        let server = UdpSocket::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
        let client = Std::bind("127.0.0.1:0")?;
        let mut messages = Pool::new(&ring, 0)?.recv_from(&server)?;
        let mut got = Vec::new();
        for round in 0..60u8 {
            client.send_to(&[round], server.local_addr()?)?;
            for _ in 0..round % 4 {
                if let Poll::Ready(message) = poll_once(&mut pin!(messages.next())) {
                    got.extend_from_slice(message?.0);
                }
                ring.submit()?;
            }
        }
        while got.len() < 60 {
            block_on(&ring, async { messages.next().await.map(|(message, _)| got.extend_from_slice(message)) })?;
        }
        assert_eq!(got, (0..60).collect::<Vec<u8>>());
    }
    Ok(())
}

#[test]
fn an_error_of_a_socket_for_messages_is_told_and_it_goes_on() -> Test {
    on_ring(|ring| {
        let pool = Pool::new(ring, 1)?;
        let (server, client) = (UdpSocket::bind(ring, "127.0.0.1:0", &SocketOptions::new())?, Std::bind("127.0.0.1:0")?);
        let gone = Std::bind("127.0.0.1:0")?.local_addr()?;
        let mut messages = pool.recv_from(&server)?;
        server.connect(gone)?;
        assert!(poll_once(&mut pin!(messages.next())).is_pending());
        block_on(ring, server.send("x")).0?;
        assert_eq!(kind(block_on(ring, messages.next()).map(drop)), Some(ErrorKind::ConnectionRefused));
        server.connect(client.local_addr()?)?;
        client.send_to(b"word", server.local_addr()?)?;
        assert_eq!(block_on(ring, messages.next())?.0, &b"word"[..]);
        Ok(())
    })
}

#[test]
fn a_buffer_without_room_for_a_message_is_refused() -> Test {
    for (size, refused) in [(HEAD - 1, true), (HEAD, true), (HEAD + 1, false)] {
        let ring = build(&settings(2, size))?;
        let server = UdpSocket::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
        let messages = Pool::new(&ring, 0)?.recv_from(&server);
        assert_eq!(kind(messages.map(drop)), refused.then_some(ErrorKind::InvalidInput), "{size}");
    }
    Ok(())
}

#[test]
fn dropped_messages_give_everything_back() -> Test {
    let ring = build(&settings(2, HEAD + 4))?;
    let pool = Pool::new(&ring, 0)?;
    let (here, there) = StdUnix::pair()?;
    let server = UnixDatagram::from_std(&ring, here)?;
    for _ in 0..5 {
        let mut messages = pool.recv_from(&server)?;
        assert!(poll_once(&mut pin!(messages.next())).is_pending());
        for text in [&b"a"[..], b"", b"b"] {
            there.send(text)?;
        }
        settle(&ring)?;
        assert_eq!(block_on(&ring, messages.next())?.0, &b"a"[..]);
        drop(messages);
        settle(&ring)?;
        // Some can be left in the socket.
        server.set_nonblocking(true)?;
        while block_on(&ring, server.recv(Vec::with_capacity(4))).0.is_ok() {}
        server.set_nonblocking(false)?;
    }
    let Ok(_) = server.into_std() else { panic!("nothing is in flight") };
    Ok(())
}
