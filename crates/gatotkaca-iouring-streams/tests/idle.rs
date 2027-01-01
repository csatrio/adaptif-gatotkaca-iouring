//! Multishot entries for which nobody waits, on a ring that has no slot left: they are stopped, so that what waits for a slot goes on (the
//! setting `stop_idle_multishot`).
//!
//! The setting `IDLE_SEEDS` in the environment runs the random test longer, and `IDLE_FIRST=<seed>` begins at a seed that failed.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;
#[path = "../../gatotkaca-iouring-core/tests/common/faults.rs"]
mod faults;

use std::{
    cell::Cell,
    io::{self, ErrorKind, Read as _, Write as _},
    net::{TcpStream as TcpClient, UdpSocket as Std},
    os::fd::{AsFd, AsRawFd, OwnedFd},
    pin::Pin,
    sync::{Arc, atomic::Ordering::SeqCst},
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::{socket::SocketOptions, work::Wait};
use gatotkaca_iouring_core::{
    net,
    ring::{Handle, SharedFd},
};
use gatotkaca_iouring_scheduler::timers::{sleep, timeout};
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler, SqPoll, TaskRun};
use gatotkaca_iouring_streams::{
    Pool, Receiver,
    net::{TcpListener, UdpSocket},
    read_file,
};

const LONG: Duration = Duration::from_secs(5);
const SLOTS: u32 = 8;

fn settings() -> GkRingBuilder {
    GkRingBuilder::new().entries(SLOTS).completions(SLOTS).udp_recv_from_multishot(true).accept_multishot(true)
}

#[test]
fn more_udp_sockets_than_slots_all_receive_again_and_again() -> Test {
    let ring = Scheduler::build(&settings(), ())?;
    let sockets = (0..3 * SLOTS)
        .map(|_| {
            let (server, client) = (UdpSocket::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?, Std::bind("127.0.0.1:0")?);
            client.connect(server.local_addr()?)?;
            Test::Ok((server, client))
        })
        .collect::<Test<Vec<_>>>()?;
    for round in 0..3 {
        for (server, client) in &sockets {
            client.send(&[round])?;
            let (result, bytes) = block_on(&ring, timeout(&*ring, LONG, server.recv(vec![0; 8])))?;
            assert_eq!((result?, bytes[0]), (1, round));
        }
    }
    Ok(())
}

#[test]
fn more_listeners_than_slots_all_accept_again_and_again() -> Test {
    let ring = Scheduler::build(&settings(), ())?;
    let listeners =
        (0..3 * SLOTS).map(|_| TcpListener::bind(&ring, "127.0.0.1:0", &SocketOptions::new())).collect::<Result<Vec<_>, _>>()?;
    for _ in 0..3 {
        for listener in &listeners {
            let client = TcpClient::connect(listener.local_addr()?)?;
            let (_, peer) = block_on(&ring, timeout(&*ring, LONG, listener.accept()))??;
            assert_eq!(peer, client.local_addr()?);
        }
    }
    Ok(())
}

#[test]
fn an_answer_does_not_wait_for_the_slots_of_streams_that_wait_for_it() -> Test {
    let ring = Scheduler::build(&settings(), ())?;
    let pool = Pool::new(&ring, 0)?;
    let pairs = (0..3 * SLOTS).map(|_| tcp_pair()).collect::<Result<Vec<_>, _>>()?;
    let mut streams = Vec::new();
    for (server, client) in pairs {
        let server = SharedFd::new(server);
        streams.push((pool.recv(&server), server, client));
    }
    for _ in 0..3 {
        for (stream, server, client) in &mut streams {
            client.write_all(b"ping")?;
            block_on(&ring, async {
                let chunk = timeout(&*ring, LONG, stream.next()).await??;
                assert_eq!(chunk.map(|chunk| chunk.to_vec()), Some(b"ping".to_vec()));
                assert_eq!(timeout(&*ring, LONG, net::send(&ring, server, b"pong", 0)).await?.0?, 4);
                Test::Ok(())
            })?;
            let mut answer = [0; 4];
            client.read_exact(&mut answer)?;
            assert_eq!(&answer, b"pong");
        }
    }
    Ok(())
}

/// Whether the tasks all end. Each is polled only when one of them was woken.
fn all_end(ring: &Scheduler, mut tasks: Vec<Pin<Box<dyn Future<Output = Test> + '_>>>) -> Test<bool> {
    let all = std::future::poll_fn(|cx| {
        let mut index = 0;
        while let Some(task) = tasks.get_mut(index) {
            match task.as_mut().poll(cx) {
                Poll::Ready(result) => {
                    drop(tasks.swap_remove(index));
                    result?;
                }
                Poll::Pending => index += 1,
            }
        }
        if tasks.is_empty() { Poll::Ready(Test::Ok(())) } else { Poll::Pending }
    });
    match block_on(ring, timeout(&**ring, LONG, all)) {
        Ok(result) => result.map(|()| true),
        Err(_) => Ok(false),
    }
}

/// Without multishot, as here with `SqPoll`, and whenever others wait for a slot, `next` is an ordinary receive.
#[test]
fn a_stream_whose_call_was_given_up_keeps_no_slot_from_what_its_task_does_next() -> Test {
    for sq_poll in [SqPoll::Off, SqPoll::On { idle: Duration::from_millis(1) }] {
        let ring = Scheduler::build(&settings().sq_poll(sq_poll), ())?;
        let pool = Pool::new(&ring, 0)?;
        let mut servers = Vec::new();
        for _ in 0..3 * SLOTS {
            let (server, mut client) = tcp_pair()?;
            servers.push(SharedFd::new(server));
            std::thread::spawn(move || {
                let mut ping = [0];
                while client.read_exact(&mut ping).is_ok() && client.write_all(b"pong").is_ok() {}
            });
        }
        let task = |server| {
            let (ring, pool) = (&ring, &pool);
            Box::pin(async move {
                let (mut stream, mut left) = (pool.recv(server), 3 * 4);
                while left > 0 {
                    match timeout(&**ring, Duration::from_millis(5), stream.next()).await {
                        Ok(chunk) => left -= chunk?.map_or(left, |chunk| chunk.len().min(left)),
                        // Nothing came for a while: ask for it.
                        Err(_) => _ = net::send(ring, server, b"!", 0).await.0?,
                    }
                }
                Test::Ok(())
            }) as Pin<Box<dyn Future<Output = Test>>>
        };
        assert!(all_end(&ring, servers.iter().map(task).collect())?, "{sq_poll:?}: they wait for each other");
    }
    Ok(())
}

/// Each kind of stream, with the only slot of the ring. `next` is given up, something else gets the slot, and nothing is lost.
#[test]
fn whatever_reads_gives_the_only_slot_back() -> Test {
    let settings = GkRingBuilder::new().entries(1).completions(1).timer_slot(false).sq_poll(SqPoll::On { idle: Duration::from_millis(1) });
    let ring = Scheduler::build(&settings.file_chunk(20), ())?;
    let pool = Pool::new(&ring, 0)?;
    macro_rules! check {
        ($next:expr, $send:expr) => {
            for _ in 0..3 {
                assert!(poll_once(&mut Box::pin($next)).is_pending());
                // It has the slot by now, and not only a place in the queue.
                ring.submit()?;
                assert!(all_end(&ring, vec![Box::pin(async { Ok(ring.start(Nop).await.map(drop)?) })])?, "the slot is taken");
                $send;
                assert!(block_on(&ring, $next)?.is_some());
            }
        };
    }
    let (reader, mut writer) = pipe()?;
    let mut chunks = pool.read(&SharedFd::new(OwnedFd::from(reader)));
    check!(chunks.next(), writer.write_all(b"x")?);
    let (server, mut client) = tcp_pair()?;
    let mut chunks = pool.recv(&SharedFd::new(server));
    check!(chunks.next(), client.write_all(b"x")?);
    let (server, client) = udp(&ring)?;
    let mut messages = pool.recv_from(&server)?;
    check!(async { messages.next().await.map(|_| Some(())) }, client.send(b"x")?);

    let file = SharedFd::new(std::fs::File::open("Cargo.toml")?);
    let mut chunks = read_file(&ring, &file, ..);
    check!(chunks.next(), {});
    Ok(())
}

#[test]
fn a_file_that_is_read_ahead_keeps_no_slot_from_what_is_done_with_a_chunk() -> Test {
    let path = std::env::temp_dir().join(format!("gk-idle-{}", std::process::id()));
    std::fs::write(&path, vec![7; 10_000])?;
    let file = SharedFd::new(std::fs::File::open(&path)?);
    std::fs::remove_file(&path)?;
    for count in [1, SLOTS - 1, SLOTS, 3 * SLOTS] {
        let ring = Scheduler::build(&settings().file_chunk(1000), ())?;
        let task = |_| {
            let (ring, file) = (&ring, &file);
            Box::pin(async move {
                let (mut chunks, mut got) = (read_file(ring, file, ..), 0);
                while let Some(chunk) = chunks.next().await? {
                    got += chunk.len();
                    // Long enough for all to have the next read done.
                    sleep(&**ring, Duration::from_millis(3)).await?;
                    ring.start(Nop).await?;
                }
                assert_eq!(got, 10_000);
                Test::Ok(())
            }) as Pin<Box<dyn Future<Output = Test>>>
        };
        assert!(all_end(&ring, (0..count).map(task).collect())?, "{count} files: they wait for each other");
    }
    Ok(())
}

/// A socket of `ring`, and one that sends to it.
fn udp(ring: &Handle) -> io::Result<(UdpSocket, Std)> {
    let (server, client) = (UdpSocket::bind(ring, "127.0.0.1:0", &SocketOptions::new())?, Std::bind("127.0.0.1:0")?);
    client.connect(server.local_addr()?)?;
    Ok((server, client))
}

/// Sockets that each received once, and whose entry runs on for nobody.
fn idle_ones(ring: &Scheduler, count: u32) -> Test<Vec<(UdpSocket, Std)>> {
    let sockets = (0..count).map(|_| udp(ring)).collect::<Result<Vec<_>, _>>()?;
    for (server, client) in &sockets {
        client.send(b"x")?;
        block_on(ring, timeout(&**ring, LONG, server.recv(vec![0; 8])))?.0?;
    }
    Ok(sockets)
}

/// How many of them have no entry any more: what is sent to these stays in the kernel.
fn stopped(ring: &Scheduler, sockets: &[(UdpSocket, Std)]) -> Test<usize> {
    for (_, client) in sockets {
        client.send(b"y")?;
    }
    for _ in 0..5 {
        ring.park_timeout(Duration::from_millis(3))?;
    }
    let mut count = 0;
    for (server, _) in sockets {
        let other = Std::from(server.as_fd().try_clone_to_owned()?);
        other.set_nonblocking(true)?;
        count += usize::from(other.recv(&mut [0; 8]).is_ok());
        other.set_nonblocking(false)?;
    }
    Ok(count)
}

#[test]
fn only_as_many_are_stopped_as_slots_are_missing_and_only_if_it_is_set() -> Test {
    // One slot is kept for timers.
    for (stop, missing) in [(true, 1), (true, 3), (false, 3)] {
        let ring = Scheduler::build(&settings().stop_idle_multishot(stop), ())?;
        let sockets = idle_ones(&ring, SLOTS - 1)?;
        let mut ops: Vec<_> = (0..missing).map(|_| ring.start(Hour::new())).collect();
        assert!(ops.iter_mut().all(|op| poll_once(op).is_pending()));
        for _ in 0..5 {
            ring.park_timeout(Duration::from_millis(3))?;
            assert!(ops.iter_mut().all(|op| poll_once(op).is_pending()));
        }
        assert_eq!(stopped(&ring, &sockets)?, if stop { missing } else { 0 });
        // What came to the others was not lost, and with those that are free again everybody goes on.
        drop(ops);
        for (server, client) in &sockets {
            client.send(b"z")?;
            assert_eq!(block_on(&ring, timeout(&*ring, LONG, server.recv(vec![0; 8])))?.0?, 1);
        }
    }
    Ok(())
}

#[test]
fn nobody_is_stopped_for_a_slot_that_a_dropped_one_leaves() -> Test {
    for with_pool in [false, true] {
        let ring = Scheduler::build(&settings(), ())?;
        let pool = Pool::new(&ring, 0)?;
        // The first to offer its slot, and so the first that is asked.
        let first: Box<dyn std::any::Any> = if with_pool {
            let (server, mut client) = tcp_pair()?;
            let mut stream = pool.recv(&SharedFd::new(server));
            client.write_all(b"x")?;
            assert!(block_on(&ring, timeout(&*ring, LONG, stream.next()))??.is_some());
            Box::new((stream, client))
        } else {
            Box::new(idle_ones(&ring, 1)?)
        };
        let sockets = idle_ones(&ring, SLOTS - 2)?;
        drop(first);
        let mut hour = ring.start(Hour::new());
        assert!(poll_once(&mut hour).is_pending());
        for _ in 0..5 {
            ring.park_timeout(Duration::from_millis(3))?;
            assert!(poll_once(&mut hour).is_pending());
        }
        assert_eq!(stopped(&ring, &sockets)?, 0, "{with_pool}");
    }
    Ok(())
}

#[test]
fn an_entry_that_somebody_waits_for_is_left_alone() -> Test {
    let ring = Scheduler::build(&settings(), ())?;
    let sockets = idle_ones(&ring, SLOTS - 1)?;
    // All of them were offered, and are needed again.
    let mut receives: Vec<_> = sockets.iter().map(|(server, _)| Box::pin(server.recv(vec![0; 8]))).collect();
    assert!(receives.iter_mut().all(|receive| poll_once(receive).is_pending()));
    let mut op = ring.start(Nop);
    assert!(poll_once(&mut op).is_pending());
    for _ in 0..5 {
        ring.park_timeout(Duration::from_millis(3))?;
        assert!(poll_once(&mut op).is_pending());
    }
    // One that is given up is offered again, though its task did not drive the ring since.
    drop(receives.pop());
    assert_eq!(block_on(&ring, timeout(&*ring, LONG, op))??, 0);
    Ok(())
}

#[test]
fn a_stream_that_somebody_waits_for_is_left_alone() -> Test {
    let ring = Scheduler::build(&settings(), ())?;
    let pool = Pool::new(&ring, 0)?;
    let pairs = (0..SLOTS - 1).map(|_| tcp_pair()).collect::<Result<Vec<_>, _>>()?;
    let mut streams: Vec<_> = pairs.into_iter().map(|(server, client)| (pool.recv(&SharedFd::new(server)), client)).collect();
    // Started and given up, and then needed again.
    assert!(streams.iter_mut().all(|(stream, _)| poll_once(&mut Box::pin(stream.next())).is_pending()));
    let mut clients = Vec::new();
    let mut nexts = Vec::new();
    for (stream, client) in &mut streams {
        clients.push(client);
        nexts.push(Box::pin(stream.next()));
    }
    assert!(nexts.iter_mut().all(|next| poll_once(next).is_pending()));
    let mut op = ring.start(Nop);
    assert!(poll_once(&mut op).is_pending());
    for _ in 0..5 {
        ring.park_timeout(Duration::from_millis(3))?;
        assert!(poll_once(&mut op).is_pending());
    }
    // It said no, and gives its slot up once it is idle again.
    clients[0].write_all(b"x")?;
    let first = nexts.swap_remove(0);
    assert_eq!(block_on(&ring, timeout(&*ring, LONG, first))??.map(|chunk| chunk.len()), Some(1));
    assert_eq!(block_on(&ring, timeout(&*ring, LONG, op))??, 0);
    Ok(())
}

#[test]
fn an_entry_takes_no_slot_that_others_wait_for() -> Test {
    for with_pool in [false, true] {
        let ring = Scheduler::build(&settings(), ())?;
        let pool = Pool::new(&ring, 0)?;
        let ((server, _client), (peer, _other)) = (udp(&ring)?, tcp_pair()?);
        let mut stream = pool.recv(&SharedFd::new(peer));
        let mut hours: Vec<_> = (0..SLOTS - 1).map(|_| ring.start(Hour::new())).collect();
        let (mut first, mut second) = (ring.start(Nop), ring.start(Nop));
        let flag = Arc::new(Flag::default());
        assert!(Pin::new(&mut first).poll(&mut Context::from_waker(&Waker::from(flag.clone()))).is_pending());
        assert!(poll_once(&mut second).is_pending());
        // There is one slot, for the first of the two. The other still waits.
        hours.pop();
        while !flag.0.load(SeqCst) {
            ring.park_timeout(Duration::from_millis(1))?;
        }
        let mut receive: Pin<Box<dyn Future<Output = ()>>> =
            if with_pool { Box::pin(async { drop(stream.next().await) }) } else { Box::pin(async { drop(server.recv(vec![0; 8]).await) }) };
        assert!(poll_once(&mut receive).is_pending());
        assert!(poll_once(&mut first).is_pending());
        assert_eq!(block_on(&ring, timeout(&*ring, LONG, first))??, 0);
        assert_eq!(block_on(&ring, timeout(&*ring, LONG, second))??, 0);
    }
    Ok(())
}

#[test]
fn a_sleep_for_several_completions_ends_with_the_slot() -> Test {
    let settings = settings().wait(Wait { completions: SLOTS, at_most: Duration::ZERO });
    let ring = Scheduler::build(&settings, ())?;
    let sockets = (0..SLOTS - 1).map(|_| udp(&ring)).collect::<Result<Vec<_>, _>>()?;
    for (server, _) in &sockets {
        // Started, and given up.
        assert!(poll_once(&mut Box::pin(server.recv(vec![0; 8]))).is_pending());
    }
    let (flag, mut op) = (Arc::new(Flag::default()), ring.start(Nop));
    assert!(Pin::new(&mut op).poll(&mut Context::from_waker(&Waker::from(flag.clone()))).is_pending());
    let start = Instant::now();
    while !flag.0.load(SeqCst) {
        ring.park_timeout(LONG)?;
        assert!(start.elapsed() < LONG, "it slept for completions that nobody can start");
    }
    Ok(())
}

/// xorshift64*.
struct Dice(Cell<u64>);

impl Dice {
    fn roll(&self, sides: usize) -> usize {
        let mut x = self.0.get();
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0.set(x);
        (x.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 16) as usize % sides
    }
}

/// Something that receives with a multishot entry, and what sends to it.
enum Socket {
    Udp(UdpSocket, Std),
    Listener(TcpListener),
    /// It is with the task while that runs.
    Stream(Vec<Receiver<SharedFd>>, SharedFd, TcpClient),
    /// Nobody sends anything for it.
    File(SharedFd),
}

/// What a task gives back at its end.
enum Done {
    Nothing,
    Stream(Box<Receiver<SharedFd>>),
}

type Work = Pin<Box<dyn Future<Output = io::Result<Done>>>>;

struct Running {
    socket: usize,
    work: Work,
    flag: Arc<Flag>,
    /// What it waits for was sent.
    sent: bool,
}

impl Socket {
    fn new(ring: &Handle, pool: &Pool, kind: usize) -> Test<Self> {
        Ok(match kind {
            0 => {
                let (server, client) = udp(ring)?;
                Self::Udp(server, client)
            }
            1 => Self::Listener(TcpListener::bind(ring, "127.0.0.1:0", &SocketOptions::new())?),
            2 => Self::File(SharedFd::new(std::fs::File::open("Cargo.toml")?)),
            _ => {
                let (server, client) = tcp_pair()?;
                // Several small pieces in a row: without this each waits 40 ms for the answer to the one before.
                client.set_nodelay(true)?;
                let server = SharedFd::new(server);
                Self::Stream(vec![pool.recv(&server)], server, client)
            }
        })
    }

    /// Take one thing that comes. A stream answers it, and gives up waiting for it as often as `gives_up`, to do something else.
    fn work(&mut self, ring: &Handle, gives_up: usize) -> Work {
        match self {
            Self::Udp(server, _) => {
                let server = server.clone();
                Box::pin(async move { server.recv(vec![0; 8]).await.0.map(|_| Done::Nothing) })
            }
            Self::Listener(listener) => {
                let listener = listener.clone();
                Box::pin(async move { listener.accept().await.map(|_| Done::Nothing) })
            }
            Self::Stream(stream, server, _) => {
                let (mut taken, server, ring) = (std::mem::take(stream), server.clone(), ring.clone());
                Box::pin(async move {
                    let Some(mut stream) = taken.pop() else { return Err(ErrorKind::NotFound.into()) };
                    for _ in 0..gives_up {
                        match timeout(&ring, Duration::from_micros(100), stream.next()).await {
                            // It came early: it is taken for what is waited for below.
                            Ok(Ok(_)) => return Ok(Done::Stream(Box::new(stream))),
                            Ok(Err(error)) => refused(&error)?,
                            Err(_) => _ = net::send(&ring, &server, b"?", 0).await,
                        }
                    }
                    // The kernel can refuse to take any: tried again, as the stream would be lost.
                    while let Err(error) = stream.next().await {
                        refused(&error)?;
                    }
                    while let Err(error) = net::send(&ring, &server, b"x", 0).await.0 {
                        refused(&error)?;
                    }
                    Ok(Done::Stream(Box::new(stream)))
                })
            }
            Self::File(file) => {
                let (file, ring) = (file.clone(), ring.clone());
                Box::pin(async move {
                    let mut chunks = read_file(&ring, &file, ..500);
                    loop {
                        match chunks.next().await {
                            Ok(Some(_)) => {}
                            Ok(None) => return Ok(Done::Nothing),
                            Err(error) => refused(&error)?,
                        }
                        if gives_up > 0 {
                            sleep(&ring, Duration::from_micros(100)).await?;
                        }
                        if let Err(error) = ring.start(Nop).await {
                            refused(&error)?;
                        }
                    }
                })
            }
        }
    }

    fn send(&mut self, clients: &mut Vec<TcpClient>) -> io::Result<()> {
        match self {
            Self::Udp(_, client) => client.send(b"x").map(drop),
            Self::Listener(listener) => {
                clients.push(TcpClient::connect(listener.local_addr()?)?);
                Ok(())
            }
            Self::Stream(_, _, client) => client.write_all(b"x"),
            Self::File(_) => Ok(()),
        }
    }
}

fn refused(error: &io::Error) -> io::Result<()> {
    let kinds = [ErrorKind::WouldBlock, ErrorKind::ResourceBusy, ErrorKind::Interrupted];
    if kinds.contains(&error.kind()) { Ok(()) } else { Err(io::Error::new(error.kind(), error.to_string())) }
}

/// More sockets than slots, of every kind, and at most as many tasks as slots: each has to go on, however long the ring may sleep.
fn storm(seed: u64) -> Test {
    let dice = Dice(Cell::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1));
    let slots = 4 << dice.roll(3);
    let settings = GkRingBuilder::new()
        .entries((slots >> dice.roll(3)) as u32)
        .completions(slots as u32)
        .accept_multishot(dice.roll(4) > 0)
        .udp_recv_from_multishot(dice.roll(4) > 0)
        .udp_recv_from_ahead([1, 128][dice.roll(2)])
        .accept_ahead([1, 128][dice.roll(2)])
        .pool_buffers(1 << dice.roll(8))
        .pool_buffer_size(64)
        .file_chunk(100 + dice.roll(400) as u32)
        .full_queue_submits([1, 8][dice.roll(2)])
        .cancel_retry([Duration::from_millis(1), Duration::ZERO, Duration::from_micros(30)][dice.roll(3)])
        .shutdown_poll([Duration::from_millis(10), Duration::ZERO, Duration::from_nanos(1)][dice.roll(3)])
        .timer_tick(Duration::from_micros(50))
        .timer_slot(dice.roll(2) == 0);
    let settings = match dice.roll(6) {
        0 => settings.sq_poll(SqPoll::On { idle: Duration::from_millis(1) }),
        1 => settings.task_run(TaskRun::Immediate),
        2 => settings.task_run(TaskRun::Cooperative),
        _ => settings,
    };
    let ring = Scheduler::build(&settings, ())?;
    let pool = Pool::new(&ring, 0)?;
    let mut sockets = (0..slots + dice.roll(2 * slots)).map(|_| Socket::new(&ring, &pool, dice.roll(4))).collect::<Test<Vec<_>>>()?;
    faults::plant([0, 0, 3, 8][dice.roll(4)], seed);
    // How many calls on each were given up. An ordinary one can still take what is sent next, before its cancel is there: so one more is sent for each,
    // and some can be left over.
    let (mut given_up, mut left_over) = (vec![0; sockets.len()], vec![false; sockets.len()]);
    // One slot can be that of the timers.
    let most = 1 + dice.roll(slots - 1);
    let (mut running, mut clients, mut done): (Vec<Running>, Vec<TcpClient>, usize) = (Vec::new(), Vec::new(), 0);
    let start = Instant::now();
    while done < 150 {
        assert!(
            start.elapsed() < LONG,
            "seed {seed}: {done} done, {} of {most} run, {} sockets, {settings:?}",
            running.len(),
            sockets.len()
        );
        while running.len() < most && dice.roll(3) > 0 {
            let socket = dice.roll(sockets.len());
            if running.iter().all(|other| other.socket != socket) {
                let work = sockets[socket].work(&ring, [0, 0, 1, 3][dice.roll(4)]);
                running.push(Running { socket, work, flag: Arc::new(Flag(true.into())), sent: false });
            }
        }
        let mut index = 0;
        while index < running.len() {
            let task = &mut running[index];
            if !task.sent && dice.roll(2) == 0 {
                if dice.roll(6) == 0 && !matches!(sockets[task.socket], Socket::Stream(..)) {
                    given_up[task.socket] += 1;
                    left_over[task.socket] = true;
                    drop(running.swap_remove(index));
                    continue;
                }
                for _ in 0..=std::mem::take(&mut given_up[task.socket]) {
                    sockets[task.socket].send(&mut clients)?;
                }
                task.sent = true;
            }
            if task.flag.0.load(SeqCst) && dice.roll(8) > 0 {
                task.flag.0.store(false, SeqCst);
                if let Poll::Ready(result) = task.work.as_mut().poll(&mut Context::from_waker(&Waker::from(task.flag.clone()))) {
                    match result {
                        Ok(end) => {
                            let nobody = matches!(sockets[task.socket], Socket::File(_));
                            assert!(task.sent || nobody || left_over[task.socket], "seed {seed}: something came that nobody sent");
                            if let (Done::Stream(stream), Socket::Stream(place, ..)) = (end, &mut sockets[task.socket]) {
                                place.push(*stream);
                            }
                            done += 1;
                            drop(running.swap_remove(index));
                        }
                        Err(error) => {
                            assert!(refused(&error).is_ok(), "seed {seed}: {error}");
                            // What was sent still comes.
                            task.work = sockets[task.socket].work(&ring, 0);
                            task.flag.0.store(true, SeqCst);
                        }
                    }
                    continue;
                }
            }
            index += 1;
        }
        let waits = !running.is_empty() && running.iter().all(|task| task.sent && !task.flag.0.load(SeqCst));
        // Everything was sent, and has to wake somebody: to sleep for longer than the whole time is to sleep over it.
        let asleep = Instant::now();
        let _ = ring.park_timeout(if waits { LONG * 2 } else { Duration::ZERO });
        assert!(asleep.elapsed() < LONG / 2, "seed {seed}: it slept over something, {settings:?}");
    }
    faults::plant(0, 0);
    // Closed at once, without a port that is kept for a minute.
    let streams = sockets.iter().filter_map(|socket| if let Socket::Stream(_, _, client) = socket { Some(client) } else { None });
    for client in clients.iter().chain(streams) {
        let now = libc::linger { l_onoff: 1, l_linger: 0 };
        // SAFETY: an open socket, and a value with its size.
        unsafe {
            libc::setsockopt(client.as_raw_fd(), libc::SOL_SOCKET, libc::SO_LINGER, (&raw const now).cast(), size_of_val(&now) as u32)
        };
    }
    drop(clients);
    Ok(())
}

#[test]
fn whoever_waits_goes_on_with_more_sockets_than_slots() -> Test {
    // UNWRAP: does not panic. Without the variable, or with something else in it, the usual number.
    let asked = |name, usual| std::env::var(name).ok().and_then(|number| number.parse().ok()).unwrap_or(usual);
    let (first, count) = (asked("IDLE_FIRST", 1), asked("IDLE_SEEDS", 60));
    for seed in first..first + count {
        storm(seed)?;
    }
    Ok(())
}
