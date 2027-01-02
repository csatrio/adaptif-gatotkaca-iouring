//! Memory and files over time: sockets and streams whose calls are given up again and again, at any moment, leave nothing behind
//! (`common/held.rs` of the core says how that is seen), and lose nothing where they promise so.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;
#[path = "../../gatotkaca-iouring-core/tests/common/held.rs"]
mod held;

use std::{
    io::{self, Read as _, Write as _},
    net::{TcpStream as TcpClient, UdpSocket as Std},
    os::fd::AsRawFd,
    sync::{Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use common::*;
use gatotkaca_iouring_contracts::socket::SocketOptions;
use gatotkaca_iouring_core::ring::{Handle, SharedFd};
use gatotkaca_iouring_scheduler::timers::timeout;
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler, SqPoll, TaskRun};
use gatotkaca_iouring_streams::{
    Pool,
    fs::{File, FileLock},
    net::{TcpListener, TcpStream, UdpSocket},
    read_file,
};
use held::growth_over;

const SHORT: Duration = Duration::from_millis(1);
const LONG: Duration = Duration::from_secs(5);

/// The tests of this file count the open files of the process: one at a time.
fn alone() -> MutexGuard<'static, ()> {
    static ONE: Mutex<()> = Mutex::new(());
    // UNWRAP: does not panic. A test that failed while it had the lock left nothing in it.
    ONE.lock().unwrap_or_else(PoisonError::into_inner)
}

/// How many files the process has open.
fn files() -> io::Result<usize> {
    Ok(std::fs::read_dir("/proc/self/fd")?.count())
}

/// `cycle` many times, and then three times as often: the thread holds no more bytes and the process no more files.
#[track_caller]
fn steady(what: &str, rounds: usize, mut cycle: impl FnMut(usize) -> Test) -> Test {
    let place = std::panic::Location::caller();
    // Counted when the bytes are: by then a multishot entry has the file of its own.
    let mut before = 0;
    let grown = growth_over(rounds, |round| {
        if round == rounds {
            before = files()?;
        }
        cycle(round)
    })?;
    let more_files = files()? as isize - before as isize;
    assert_eq!((grown, more_files), (0, 0), "{place}: {what}: bytes and files more after three times as many");
    Ok(())
}

fn ring(settings: GkRingBuilder) -> io::Result<Scheduler> {
    Scheduler::build(&settings.entries(8), ())
}

/// A future that was polled once, and is dropped with what it had begun.
fn begun<F: Future>(future: F) {
    let mut future = Box::pin(future);
    assert!(poll_once(&mut future).is_pending());
}

/// Let the ring take what was cancelled, without waiting for anything else.
fn drive(ring: &Scheduler) -> io::Result<()> {
    ring.park_timeout(SHORT)
}

#[test]
fn reads_of_a_connection_that_are_given_up_leave_nothing_and_lose_nothing() -> Test {
    let _alone = alone();
    let ring = ring(GkRingBuilder::new())?;
    let handle: &Handle = &ring;
    let (mut client, server) = tcp_pair()?;
    let server = TcpStream::from_std(handle, server)?;
    steady("reads", held::ROUNDS, |round| {
        match round % 5 {
            0 => begun(server.read(vec![0; 8])),
            1 => {
                let mut read = Box::pin(server.read(vec![0; 8]));
                assert!(poll_once(&mut read).is_pending());
                ring.submit()?;
            }
            2 => {
                server.set_read_timeout(Some(SHORT))?;
                let (result, _) = block_on(&ring, server.read(vec![0; 8]));
                assert!(result.is_err(), "nothing was sent");
                server.set_read_timeout(None)?;
            }
            3 => assert!(block_on(&ring, timeout(handle, SHORT, server.read(vec![0; 8]))).is_err()),
            _ => {
                // The limit is over as the bytes come, or just before: they are the result, or that of the next read.
                server.set_read_timeout(Some(SHORT))?;
                let mut read = Box::pin(server.read_exact(vec![0; 3]));
                assert!(poll_once(&mut read).is_pending());
                ring.submit()?;
                std::thread::sleep(SHORT);
                client.write_all(&[round as u8; 3])?;
                let (result, mut buf) = block_on(&ring, read);
                server.set_read_timeout(None)?;
                if result.is_err() {
                    let (result, read) = block_on(&ring, timeout(handle, LONG, server.read_exact(vec![0; 3])))?;
                    result?;
                    buf = read;
                }
                assert_eq!(buf, [round as u8; 3]);
                return Ok(());
            }
        }
        // What was dropped is cancelled before something comes that it could take.
        drive(&ring)?;
        client.write_all(&[round as u8; 3])?;
        let (result, buf) = block_on(&ring, timeout(handle, LONG, server.read_exact(vec![0; 3])))?;
        result?;
        assert_eq!(buf, [round as u8; 3]);
        Ok(())
    })
}

#[test]
fn accepts_that_are_given_up_leave_nothing_and_no_connection_open() -> Test {
    let _alone = alone();
    for multishot in [false, true] {
        let ring = ring(GkRingBuilder::new().accept_multishot(multishot))?;
        let handle: &Handle = &ring;
        let listener = TcpListener::bind(handle, "127.0.0.1:0", &SocketOptions::new())?;
        let address = listener.local_addr()?;
        steady(if multishot { "multishot accepts" } else { "accepts" }, held::ROUNDS / 3, |round| {
            match round % 4 {
                0 => begun(listener.accept()),
                1 => {
                    let mut accept = Box::pin(listener.accept());
                    assert!(poll_once(&mut accept).is_pending());
                    ring.submit()?;
                }
                2 => assert!(block_on(&ring, timeout(handle, SHORT, listener.accept())).is_err()),
                _ => {}
            }
            drive(&ring)?;
            // Whoever comes then is accepted, by the next call.
            let mut client = TcpClient::connect(address)?;
            let (server, peer) = block_on(&ring, timeout(handle, LONG, listener.accept()))??;
            assert_eq!(peer, client.local_addr()?);
            drop(server);
            drive(&ring)?;
            client.set_read_timeout(Some(LONG))?;
            assert_eq!(client.read(&mut [0; 1])?, 0, "the connection is still open on our side");
            Ok(())
        })?;
    }
    Ok(())
}

/// A listener that goes while connections wait there that nobody took.
#[test]
fn listeners_that_go_with_connections_nobody_took_leave_nothing() -> Test {
    let _alone = alone();
    for multishot in [false, true] {
        let ring = ring(GkRingBuilder::new().accept_multishot(multishot))?;
        let handle: &Handle = &ring;
        steady(if multishot { "multishot listeners" } else { "listeners" }, held::ROUNDS / 3, |round| {
            let listener = TcpListener::bind(handle, "127.0.0.1:0", &SocketOptions::new())?;
            let address = listener.local_addr()?;
            let mut accept = Some(Box::pin(listener.accept()));
            assert!(accept.as_mut().is_some_and(|accept| poll_once(accept).is_pending()));
            ring.submit()?;
            if round % 2 == 0 {
                accept = None;
            }
            let mut clients = [TcpClient::connect(address)?, TcpClient::connect(address)?];
            if round % 4 < 2 {
                drive(&ring)?;
            }
            drop(accept);
            drop(listener);
            for _ in 0..3 {
                drive(&ring)?;
            }
            for client in &mut clients {
                client.set_read_timeout(Some(LONG))?;
                // Closed or reset, but not open.
                assert!(!matches!(client.read(&mut [0; 1]), Ok(count) if count > 0));
            }
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn receives_of_messages_that_are_given_up_leave_nothing_and_lose_nothing() -> Test {
    let _alone = alone();
    for multishot in [false, true] {
        let ring = ring(GkRingBuilder::new().udp_recv_from_multishot(multishot))?;
        let handle: &Handle = &ring;
        let client = Std::bind("127.0.0.1:0")?;
        let own = UdpSocket::bind(handle, "127.0.0.1:0", &SocketOptions::new())?;
        steady(if multishot { "multishot messages" } else { "messages" }, held::ROUNDS, |round| {
            // One socket for all, or one that comes and goes.
            let fresh = if round % 2 == 0 { Some(UdpSocket::bind(handle, "127.0.0.1:0", &SocketOptions::new())?) } else { None };
            let server = fresh.as_ref().map_or(&own, |fresh| fresh);
            match round % 5 {
                0 => begun(server.recv_from(vec![0; 8])),
                1 => {
                    let mut receive = Box::pin(server.recv(vec![0; 8]));
                    assert!(poll_once(&mut receive).is_pending());
                    ring.submit()?;
                }
                2 => {
                    server.set_read_timeout(Some(SHORT))?;
                    let (result, _) = block_on(&ring, server.recv_from(vec![0; 8]));
                    assert!(result.is_err(), "nothing was sent");
                    server.set_read_timeout(None)?;
                }
                3 => assert!(block_on(&ring, timeout(handle, SHORT, server.peek_from(vec![0; 8]))).is_err()),
                _ => {}
            }
            drive(&ring)?;
            client.send_to(&[round as u8; 3], server.local_addr()?)?;
            let (result, buf) = block_on(&ring, timeout(handle, LONG, server.recv_from(vec![0; 8])))?;
            assert_eq!((result?, &buf[..3]), ((3, client.local_addr()?), &[round as u8; 3][..]));
            if fresh.is_some() && round % 3 == 0 {
                // One that nobody takes, when the socket goes: with multishot it was received ahead.
                client.send_to(b"late", server.local_addr()?)?;
                drive(&ring)?;
            }
            drop(fresh);
            Ok(drive(&ring)?)
        })?;
    }
    Ok(())
}

#[test]
fn streams_of_a_pool_whose_calls_are_given_up_leave_nothing_and_lose_nothing() -> Test {
    let _alone = alone();
    let ring = ring(GkRingBuilder::new())?;
    let handle: &Handle = &ring;
    let pool = Pool::new(handle, 0)?;
    let (mut client, server) = tcp_pair()?;
    let server = SharedFd::new(server);
    let mut kept = pool.recv(&server);
    let mut sent = 0u8;
    steady("streams of a pool", held::ROUNDS, |round| {
        // A stream that stays, or one for each time: the bytes are those of the socket either way.
        let mut fresh = if round % 2 == 0 { Some(pool.recv(&server)) } else { None };
        let stream = fresh.as_mut().map_or(&mut kept, |fresh| fresh);
        match round % 3 {
            0 => begun(stream.next()),
            1 => {
                let mut next = Box::pin(stream.next());
                assert!(poll_once(&mut next).is_pending());
                ring.submit()?;
            }
            _ => assert!(block_on(&ring, timeout(handle, SHORT, stream.next())).is_err()),
        }
        if round % 4 == 0 {
            drive(&ring)?;
        }
        let bytes = [sent, sent.wrapping_add(1), sent.wrapping_add(2)];
        sent = sent.wrapping_add(3);
        client.write_all(&bytes)?;
        let mut came = Vec::new();
        while came.len() < 3 {
            let chunk = block_on(&ring, timeout(handle, LONG, stream.next()))??;
            came.extend_from_slice(chunk.ok_or_else(|| Failure::missing("a chunk"))?);
        }
        assert_eq!(came, bytes, "round {round}");
        drop(fresh);
        Ok(())
    })
}

/// Pools that come and go with a stream in flight.
#[test]
fn pools_that_go_leave_nothing() -> Test {
    let _alone = alone();
    let ring = ring(GkRingBuilder::new())?;
    let handle: &Handle = &ring;
    let (mut client, server) = tcp_pair()?;
    let server = SharedFd::new(server);
    steady("pools", held::ROUNDS / 3, |round| {
        let pool = Pool::new(handle, 3)?;
        let mut stream = pool.recv(&server);
        client.write_all(b"abc")?;
        let chunk = block_on(&ring, timeout(handle, LONG, stream.next()))??;
        assert_eq!(chunk.map(|chunk| chunk.to_vec()), Some(b"abc".to_vec()));
        if round % 2 == 0 {
            begun(stream.next());
        }
        if round % 3 == 0 {
            drop(pool);
            drop(stream);
        } else {
            drop(stream);
            drop(pool);
        }
        // The group is free again once the ring took the end of the stream.
        for _ in 0..3 {
            drive(&ring)?;
        }
        Ok(())
    })
}

#[test]
fn readers_of_a_file_that_are_given_up_leave_nothing() -> Test {
    let _alone = alone();
    let ring = ring(GkRingBuilder::new().file_chunk(4096))?;
    let handle: &Handle = &ring;
    let path = std::env::temp_dir().join(format!("gatotkaca-iouring-streams-memory-{}", std::process::id()));
    std::fs::write(&path, vec![7; 5 * 4096])?;
    let file = SharedFd::new(std::fs::File::open(&path)?);
    std::fs::remove_file(&path)?;
    steady("readers of a file", held::ROUNDS, |round| {
        let mut reader = read_file(handle, &file, ..);
        match round % 4 {
            0 => {}
            1 => begun(reader.next()),
            2 => {
                // One chunk, with the next one under way.
                let chunk = block_on(&ring, reader.next())?;
                assert_eq!(chunk.map(|chunk| chunk.len()), Some(4096));
            }
            _ => {
                let mut count = 0;
                while let Some(chunk) = block_on(&ring, reader.next())? {
                    assert!(chunk.iter().all(|byte| *byte == 7));
                    count += chunk.len();
                    if round % 8 == 3 {
                        // Its call is given up, and the chunk comes all the same.
                        begun(reader.next());
                    }
                }
                assert_eq!(count, 5 * 4096);
            }
        }
        drop(reader);
        Ok(drive(&ring)?)
    })
}

/// Calls of a file that are given up at any moment: before the kernel saw them, in flight, and done but not looked at.
#[test]
fn calls_of_a_file_that_are_given_up_leave_nothing() -> Test {
    let _alone = alone();
    let path = std::env::temp_dir().join(format!("gatotkaca-iouring-streams-memory-file-{}", std::process::id()));
    let lock_path = path.with_extension("lock");
    std::fs::write(&path, vec![b'7'; 20_000])?;
    for settings in kinds() {
        let ring = ring(settings.file_chunk(4096))?;
        let handle: &Handle = &ring;
        let options = File::options().read(true).write(true).clone();
        let file = block_on(&ring, options.open(handle, &path))?;
        let locked = block_on(&ring, options.open(handle, &path))?;
        locked.try_lock()?;
        steady("calls of a file", held::ROUNDS / 3, |round| {
            // Polled as often as this, with the ring driven in between.
            let polls = 1 + round / 12 % 3;
            macro_rules! given_up {
                ($call:expr) => {{
                    let mut call = Box::pin(async { drop($call.await) });
                    for _ in 0..polls {
                        if poll_once(&mut call).is_ready() {
                            break;
                        }
                        drive(&ring)?;
                    }
                }};
            }
            match round % 12 {
                0 => given_up!(options.open(handle, &path)),
                1 => given_up!(file.read(Vec::with_capacity(500))),
                2 => given_up!(file.read_to_end(Vec::new())),
                3 => given_up!(file.read_vectored(vec![Vec::with_capacity(500), vec![0; 3]])),
                4 => given_up!(file.write_all_at(vec![b'7'; 500], 0)),
                5 => given_up!(file.write_vectored(vec!["7", "77"])),
                6 => given_up!(file.metadata()),
                7 => given_up!(file.lock()),
                8 => given_up!(file.set_len(20_000)),
                9 => given_up!(FileLock::lock(handle, &lock_path)),
                10 => given_up!(async { FileLock::lock(handle, &lock_path).await?.remove().await }),
                _ => {
                    let other = file.try_clone()?;
                    given_up!(other.sync_all());
                }
            }
            for _ in 0..3 {
                drive(&ring)?;
            }
            // And the file is as good as before, and nobody has the lock.
            drop(block_on(&ring, FileLock::try_lock(handle, &lock_path))?);
            file.rewind()?;
            let (result, buf) = block_on(&ring, file.read_exact(vec![0; 600]));
            result?;
            assert!(buf.iter().all(|byte| *byte == b'7'));
            Ok(())
        })?;
        drop(ring);
        assert!(file.into_std().is_ok(), "nothing in flight has it");
    }
    std::fs::remove_file(&lock_path)?;
    Ok(std::fs::remove_file(&path)?)
}

/// The rings that take completions at other moments than the usual one.
fn kinds() -> [GkRingBuilder; 4] {
    [
        GkRingBuilder::new(),
        GkRingBuilder::new().task_run(TaskRun::Cooperative),
        GkRingBuilder::new().task_run(TaskRun::Immediate),
        GkRingBuilder::new().sq_poll(SqPoll::On { idle: SHORT }),
    ]
}

/// Make a buffer of the socket as small as the kernel lets it be.
fn small(socket: &impl AsRawFd, which: libc::c_int) -> io::Result<()> {
    let size: libc::c_int = 1;
    // SAFETY: an open socket, and an integer of the size that is told.
    let set =
        unsafe { libc::setsockopt(socket.as_raw_fd(), libc::SOL_SOCKET, which, (&raw const size).cast(), size_of::<libc::c_int>() as u32) };
    if set == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
}

/// A peer that does not read: the writes run out of time, with a part sent or nothing. Each tells how much, and the peer finds exactly those
/// bytes, in order.
#[test]
fn writes_that_run_out_of_time_tell_what_was_sent_and_leave_nothing() -> Test {
    let _alone = alone();
    for (kind, settings) in kinds().into_iter().enumerate() {
        let ring = ring(settings)?;
        let handle: &Handle = &ring;
        let (mut client, server) = tcp_pair()?;
        // Little room on the way, so that it is full soon.
        small(&client, libc::SO_RCVBUF)?;
        small(&server, libc::SO_SNDBUF)?;
        let server = TcpStream::from_std(handle, server)?;
        server.set_write_timeout(Some(SHORT))?;
        client.set_read_timeout(Some(LONG))?;
        let (mut sent, mut read) = (0usize, 0usize);
        let byte = |at: usize| (at % 251) as u8;
        steady("writes", held::ROUNDS / 6, |round| {
            // Until the peer has no room and a write gives up, and once more.
            let mut gave_up = 0;
            while gave_up < 2 {
                let bytes: Vec<u8> = (sent..sent + 6_000).map(byte).collect();
                match block_on(&ring, timeout(handle, LONG, server.write(bytes)))?.0 {
                    Ok(count) => sent += count,
                    Err(_) => gave_up += 1,
                }
            }
            let mut came = vec![0; sent - read];
            client.read_exact(&mut came)?;
            let wrong = came.iter().enumerate().find(|(at, came)| **came != byte(read + at));
            assert_eq!(wrong, None, "ring {kind}, round {round}: the first byte that is not the one sent there, of {}", came.len());
            read = sent;
            Ok(())
        })?;
    }
    Ok(())
}

/// The reads and the streams of a pool again, on the other rings: there a cancel meets what is just being done.
#[test]
fn what_is_given_up_leaves_nothing_and_loses_nothing_on_any_kind_of_ring() -> Test {
    let _alone = alone();
    for (kind, settings) in kinds().into_iter().enumerate().skip(1) {
        let ring = ring(settings.accept_multishot(true).udp_recv_from_multishot(true))?;
        let handle: &Handle = &ring;
        let pool = Pool::new(handle, 0)?;
        let (mut client, server) = tcp_pair()?;
        let (mut to_stream, stream) = tcp_pair()?;
        let server = TcpStream::from_std(handle, server)?;
        let stream = SharedFd::new(stream);
        let mut chunks = pool.recv(&stream);
        let listener = TcpListener::bind(handle, "127.0.0.1:0", &SocketOptions::new())?;
        server.set_read_timeout(Some(SHORT))?;
        steady("on another ring", held::ROUNDS / 3, |round| {
            // Limits that are over as something comes, or just before: it is the result, or that of the next call.
            let bytes = [round as u8, 1, 2];
            let (mut read, mut next) = (Box::pin(server.read_exact(vec![0; 3])), Box::pin(timeout(handle, SHORT, chunks.next())));
            let mut accept = Box::pin(listener.accept());
            assert!(poll_once(&mut read).is_pending() && poll_once(&mut next).is_pending() && poll_once(&mut accept).is_pending());
            ring.submit()?;
            if round % 2 == 0 {
                std::thread::sleep(SHORT);
            }
            client.write_all(&bytes)?;
            to_stream.write_all(&bytes)?;
            let mut peer = TcpClient::connect(listener.local_addr()?)?;
            let ((result, mut buf), chunk, accepted) = block_on(&ring, async { (read.await, next.await, accept.await) });
            if result.is_err() {
                let (result, again) = block_on(&ring, timeout(handle, LONG, server.read_exact(vec![0; 3])))?;
                result?;
                buf = again;
            }
            assert_eq!(buf, bytes, "ring {kind}, round {round}: the read");
            let mut came = match chunk {
                // UNWRAP: does not panic. Without a chunk nothing came yet.
                Ok(chunk) => chunk?.map(|chunk| chunk.to_vec()).unwrap_or_default(),
                Err(_) => Vec::new(),
            };
            while came.len() < 3 {
                let chunk = block_on(&ring, timeout(handle, LONG, chunks.next()))??;
                came.extend_from_slice(chunk.ok_or_else(|| Failure::missing("a chunk"))?);
            }
            assert_eq!(came, bytes, "ring {kind}, round {round}: the stream");
            let connection = match accepted {
                Ok((connection, _)) => connection,
                Err(_) => block_on(&ring, timeout(handle, LONG, listener.accept()))??.0,
            };
            drop(connection);
            drive(&ring)?;
            peer.set_read_timeout(Some(LONG))?;
            assert_eq!(peer.read(&mut [0; 1])?, 0, "ring {kind}, round {round}: the connection is still open on our side");
            Ok(())
        })?;
    }
    Ok(())
}
