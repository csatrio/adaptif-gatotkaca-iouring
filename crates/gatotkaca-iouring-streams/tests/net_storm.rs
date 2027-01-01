//! Random work on the sockets of `net` and on streams of a pool, by tasks that are polled only when they are woken, on rings of many settings:
//! every byte and every message arrives once and in order, whatever time limits are over meanwhile, and everything ends.
//! `NET_SEEDS=5000 cargo test --release -p gatotkaca-iouring-streams --test net_storm` runs it longer, `NET_FIRST=<seed>` begins at a seed that failed.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;
#[path = "../../gatotkaca-iouring-core/tests/common/faults.rs"]
mod faults;

use std::{
    cell::Cell,
    io::{self, ErrorKind},
    net::Shutdown,
    os::{fd::AsRawFd, linux::net::SocketAddrExt as _, unix::net::SocketAddr as UnixAddress},
    pin::Pin,
    rc::Rc,
    sync::{
        Arc,
        atomic::{
            AtomicU32,
            Ordering::{Relaxed, SeqCst},
        },
    },
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::{buf::IoBufMut, socket::SocketOptions};
use gatotkaca_iouring_core::ring::Handle;
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler, SqPoll, TaskRun};
use gatotkaca_iouring_streams::{
    MESSAGE_HEAD, Pool,
    net::{TcpListener, TcpStream, UnixDatagram, UnixListener, UnixStream},
};

/// xorshift: the same storm for the same seed.
#[derive(Clone)]
struct Dice(Rc<Cell<u64>>);

impl Dice {
    fn new(seed: u64) -> Self {
        Self(Rc::new(Cell::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)))
    }

    fn roll(&self, sides: usize) -> usize {
        let mut x = self.0.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0.set(x);
        (x >> 11) as usize % sides
    }
}

/// The byte at a place of the stream `id`: no two streams are alike.
fn byte(id: usize, at: usize) -> u8 {
    (at.wrapping_mul(2_654_435_761) >> 13 ^ id.wrapping_mul(37)) as u8
}

fn content(id: usize, at: usize, len: usize) -> Vec<u8> {
    (at..at + len).map(|at| byte(id, at)).collect()
}

fn check(id: usize, at: usize, came: &[u8]) {
    let wrong = came.iter().enumerate().position(|(i, got)| *got != byte(id, at + i));
    assert_eq!(wrong, None, "stream {id}: {} bytes at {at}", came.len());
}

/// Ends without having done anything, and is tried again: the time was over, or the ring had no room and does not make any.
fn nothing_done(error: &io::Error) -> bool {
    matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::ResourceBusy)
}

/// Comes back on the next poll.
async fn pause() {
    let mut first = true;
    std::future::poll_fn(|cx| {
        if std::mem::take(&mut first) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(())
    })
    .await;
}

#[derive(Clone)]
struct Plan {
    dice: Dice,
    /// Every wait has a limit: there are not enough slots for all to wait at once.
    always_limited: bool,
    /// The kernel refuses at times, so that an operation can be refused too.
    faults: bool,
    /// The buffers of the pool have room for the messages.
    messages: bool,
}

impl Plan {
    fn limit(&self) -> Option<Duration> {
        (self.always_limited || self.dice.roll(3) == 0).then(|| Duration::from_millis(1 + self.dice.roll(6) as u64))
    }
}

/// The two tasks of one direction, for each kind of stream.
macro_rules! direction {
    ($write:ident, $read:ident, $socket:ty) => {
        async fn $write(plan: Plan, socket: $socket, id: usize, total: usize) -> Test {
            let (dice, mut sent) = (&plan.dice, 0);
            while sent < total {
                let limit = plan.limit();
                socket.set_write_timeout(limit)?;
                let len = (1 + dice.roll([10, 5_000, 200_000][dice.roll(3)])).min(total - sent);
                let bytes = content(id, sent, len);
                let result = match dice.roll(3) {
                    0 => socket.write_vectored(bytes.chunks(1 + len / 7).map(<[u8]>::to_vec).collect()).await.0,
                    // After an error it does not tell how much was sent.
                    1 if limit.is_none() && !plan.faults => match socket.write_all(bytes).await.0 {
                        Ok(()) => Ok(len),
                        Err(error) => return Err(error.into()),
                    },
                    _ => socket.write(bytes).await.0,
                };
                match result {
                    Ok(n) => {
                        assert!(n == len || (n > 0 && limit.is_some()), "{n} of {len} with {limit:?}");
                        sent += n;
                    }
                    Err(error) if nothing_done(&error) => pause().await,
                    Err(error) => return Err(error.into()),
                }
            }
            socket.shutdown(Shutdown::Write)?;
            Ok(())
        }

        async fn $read(plan: Plan, socket: $socket, pool: Pool, id: usize, total: usize) -> Test {
            let (dice, mut got) = (&plan.dice, 0);
            loop {
                socket.set_read_timeout(plan.limit())?;
                let room = 1 + dice.roll([10, 5_000, 100_000][dice.roll(3)]);
                let result = match dice.roll(5) {
                    0 => {
                        let bufs = (0..1 + dice.roll(4)).map(|_| Vec::with_capacity(room)).collect::<Vec<_>>();
                        let (result, bufs) = socket.read_vectored(bufs).await;
                        if let Ok(n) = &result {
                            let came = bufs.concat();
                            assert_eq!(came.len(), *n);
                            check(id, got, &came);
                        }
                        result
                    }
                    1 => {
                        let (result, part) = socket.read_exact(Vec::with_capacity(room).into_slice_mut(..room)?).await;
                        let came = part.into_inner();
                        check(id, got, &came);
                        got += came.len();
                        match result {
                            Ok(()) => assert_eq!(came.len(), room),
                            Err(error) if error.kind() == ErrorKind::UnexpectedEof => break,
                            Err(error) if nothing_done(&error) => pause().await,
                            Err(error) => return Err(error.into()),
                        }
                        continue;
                    }
                    2 if !plan.always_limited => {
                        // A few chunks as a stream, and nothing may be under way when it is dropped: so it goes on to the end.
                        let mut chunks = pool.recv(&socket);
                        loop {
                            match chunks.next().await {
                                Ok(Some(chunk)) => {
                                    check(id, got, chunk);
                                    got += chunk.len();
                                }
                                Ok(None) => break,
                                Err(error) if nothing_done(&error) => pause().await,
                                Err(error) => return Err(error.into()),
                            }
                        }
                        break;
                    }
                    _ => {
                        let (result, came) = socket.read(Vec::with_capacity(room)).await;
                        if let Ok(n) = &result {
                            assert_eq!(came.len(), *n);
                            check(id, got, &came);
                        }
                        result
                    }
                };
                match result {
                    Ok(0) => break,
                    Ok(n) => got += n,
                    Err(error) if nothing_done(&error) => pause().await,
                    Err(error) => return Err(error.into()),
                }
            }
            assert_eq!(got, total, "stream {id} ended early");
            Ok(())
        }
    };
}

direction!(write_tcp, read_tcp, TcpStream);
direction!(write_unix, read_unix, UnixStream);

/// Whether an empty message follows this one.
fn empty_follows(id: usize, number: usize) -> bool {
    (id + number).is_multiple_of(5)
}

/// Numbered messages, some with an empty one behind, more than the queue of the receiver holds.
async fn send_messages(plan: Plan, socket: UnixDatagram, to: UnixAddress, id: usize, count: usize) -> Test {
    let connected = plan.dice.roll(2) == 0;
    if connected {
        socket.connect_addr(&to)?;
    }
    let (mut next, mut empty) = (0, false);
    while next < count {
        socket.set_write_timeout(plan.limit())?;
        let text = if empty { Vec::new() } else { format!("{id} {next}").into_bytes() };
        let len = text.len();
        let (result, back) = if connected { socket.send(text).await } else { socket.send_to_addr(text, &to).await };
        assert_eq!(back.len(), len);
        match result {
            Ok(n) => {
                assert_eq!(n, len);
                empty = !empty && empty_follows(id, next);
                next += usize::from(!empty);
            }
            Err(error) if nothing_done(&error) => pause().await,
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

async fn receive_messages(plan: Plan, socket: UnixDatagram, pool: Pool, senders: usize, count: usize) -> Test {
    let mut next = vec![0; senders];
    let mut empty = (0..senders).map(|id| (0..count).filter(|number| empty_follows(id, *number)).count()).sum::<usize>();
    let mut check = |came: &[u8]| {
        if came.is_empty() {
            assert!(empty > 0, "an empty message that nobody sent");
            empty -= 1;
        } else {
            let text = std::str::from_utf8(came)?;
            let (id, number) = text.split_once(' ').ok_or_else(|| Failure::missing("the number of a message"))?;
            let id: usize = id.parse()?;
            assert_eq!(number.parse::<usize>()?, next[id], "of sender {id}");
            next[id] += 1;
        }
        Test::Ok(empty > 0 || next.iter().any(|next| *next < count))
    };
    let mut more = true;
    // From one entry to the end, as with a stream. Not if its buffers have no room for the messages.
    if !plan.always_limited && plan.dice.roll(2) == 0 && plan.messages {
        let mut messages = pool.recv_from(&socket)?;
        while more {
            match messages.next().await {
                Ok((message, from)) => {
                    assert!(from.is_unnamed());
                    more = check(message)?;
                }
                Err(error) if nothing_done(&error) => pause().await,
                Err(error) => return Err(error.into()),
            }
            if plan.dice.roll(20) == 0 {
                pause().await;
            }
        }
    }
    while more {
        socket.set_read_timeout(plan.limit())?;
        let (result, came) = socket.recv(Vec::with_capacity(64)).await;
        match result {
            Ok(_) => more = check(&came)?,
            Err(error) if nothing_done(&error) => pause().await,
            Err(error) => return Err(error.into()),
        }
        if plan.dice.roll(20) == 0 {
            pause().await;
        }
    }
    Ok(())
}

/// Drop `future` if it did not end after `polls` polls, each when it was woken or a little later.
async fn give_up<F: Future>(future: F, polls: usize) -> Option<F::Output> {
    let mut future = std::pin::pin!(future);
    let mut left = polls;
    std::future::poll_fn(|cx| {
        // Another waker each time: only the last one counts.
        let waker = Waker::from(Arc::new(Passed(cx.waker().clone())));
        if let Poll::Ready(output) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
            return Poll::Ready(Some(output));
        }
        if left == 0 {
            return Poll::Ready(None);
        }
        left -= 1;
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await
}

struct Passed(Waker);

impl std::task::Wake for Passed {
    fn wake(self: Arc<Self>) {
        self.0.wake_by_ref();
    }
}

/// Starts what waits and gives it up, at any moment. What is left behind shows in the files and slots that are open in the end.
async fn change_ones_mind(plan: Plan, ring: Handle, pool: Pool, rounds: usize) -> Test {
    let dice = &plan.dice;
    static COUNT: AtomicU32 = AtomicU32::new(0);
    // Most over a Unix socket: closed TCP connections keep their ports for a minute.
    let place = format!("gk-net-storm-{}-listener-{}", std::process::id(), COUNT.fetch_add(1, Relaxed));
    let place = UnixAddress::from_abstract_name(place)?;
    let (tcp, unix) =
        (TcpListener::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?, UnixListener::bind_addr(&ring, &place, &SocketOptions::new())?);
    let (here, there) = UnixStream::pair(&ring)?;
    let (one, other) = UnixDatagram::pair(&ring)?;
    let may = |error: &io::Error| nothing_done(error) || error.kind() == ErrorKind::TimedOut;
    for _ in 0..rounds {
        let polls = dice.roll(4);
        here.set_read_timeout(plan.limit())?;
        one.set_read_timeout(plan.limit())?;
        one.set_write_timeout(plan.limit())?;
        let failed = match dice.roll(9) {
            7 if plan.messages => {
                let mut messages = pool.recv_from(&one)?;
                give_up(messages.next(), polls).await.and_then(|result| result.map(drop).err())
            }
            0 => {
                let client = std::os::unix::net::UnixStream::connect_addr(&place)?;
                let accepted = give_up(unix.accept(), polls).await;
                drop(client);
                accepted.and_then(Result::err)
            }
            1 => give_up(UnixStream::connect_addr(&ring, &place, &SocketOptions::new()), polls).await.and_then(Result::err),
            2 if dice.roll(20) == 0 => {
                let limit = Duration::from_micros(1 + dice.roll(300) as u64);
                give_up(TcpStream::connect_timeout(&ring, &tcp.local_addr()?, limit, &SocketOptions::new()), polls)
                    .await
                    .and_then(Result::err)
            }
            3 => give_up(here.read(Vec::with_capacity(8)), polls).await.and_then(|(result, _)| result.err()),
            4 => give_up(there.write_all("some"), polls).await.and_then(|(result, _)| result.err()),
            5 => give_up(one.recv_from(Vec::with_capacity(8)), polls).await.and_then(|(result, _)| result.err()),
            6 => give_up(other.send("some"), polls).await.and_then(|(result, _)| result.err()),
            _ => {
                let mut chunks = pool.recv(&here);
                give_up(chunks.next(), polls).await.and_then(|result| result.map(drop).err())
            }
        };
        if let Some(error) = failed.filter(|error| !may(error)) {
            return Err(error.into());
        }
        // Room in the queues of the listener and of the sockets.
        for fd in [tcp.as_raw_fd(), unix.as_raw_fd()] {
            // SAFETY: an open file, flags and no memory. What comes is a new descriptor, or an error.
            unsafe {
                libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK);
                loop {
                    match libc::accept(fd, std::ptr::null_mut(), std::ptr::null_mut()) {
                        -1 => break,
                        accepted => libc::close(accepted),
                    };
                }
                libc::fcntl(fd, libc::F_SETFL, 0);
            }
        }
        for fd in [here.as_raw_fd(), one.as_raw_fd()] {
            // SAFETY: an open socket, and memory for that much.
            while unsafe { libc::recv(fd, [0u8; 64].as_mut_ptr().cast(), 64, libc::MSG_DONTWAIT) } > 0 {}
        }
    }
    Ok(())
}

fn small_buffers(socket: &impl AsRawFd, dice: &Dice) {
    if dice.roll(2) == 0 {
        let size = 2_000 + dice.roll(30_000) as i32;
        for option in [libc::SO_SNDBUF, libc::SO_RCVBUF] {
            // SAFETY: an open socket and an `int`.
            let set = unsafe { libc::setsockopt(socket.as_raw_fd(), libc::SOL_SOCKET, option, (&raw const size).cast(), 4) };
            assert_eq!(set, 0);
        }
    }
}

async fn tcp(ring: Handle, dice: Dice) -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
    small_buffers(&listener, &dice);
    let client = TcpStream::connect(&ring, listener.local_addr()?, &SocketOptions::new()).await?;
    Ok((client, listener.accept().await?.0))
}

struct Task {
    name: String,
    future: Pin<Box<dyn Future<Output = Test>>>,
    flag: Arc<Flag>,
}

fn settings(dice: &Dice) -> (GkRingBuilder, bool) {
    let few = dice.roll(3) == 0;
    let entries = 4 << dice.roll(4);
    let settings = GkRingBuilder::new()
        .entries(entries)
        .completions(if few { entries.max(4) } else { 256 })
        .pool_buffers(1 << dice.roll(6))
        .pool_ready(1 + dice.roll(8) as u16)
        .pool_buffer_size(100 + dice.roll(20_000) as u32)
        .full_queue_submits([1, 8][dice.roll(2)])
        .submit_all(dice.roll(2) == 0)
        .cancel_retry([Duration::from_millis(1), Duration::ZERO, Duration::from_micros(30)][dice.roll(3)])
        .shutdown_poll([Duration::from_millis(10), Duration::ZERO, Duration::from_nanos(1)][dice.roll(3)])
        .accept_multishot(dice.roll(2) == 0)
        .accept_ahead(1 + dice.roll(4) as u32)
        .stop_idle_multishot(dice.roll(4) > 0)
        .timer_slot(dice.roll(3) > 0)
        .timer_tick(Duration::from_nanos([1_000_000, 100_000, 7_000, 1, 0][dice.roll(5)]));
    let settings = match dice.roll(6) {
        0 => settings.sq_poll(SqPoll::On { idle: Duration::from_millis(1) }),
        1 => settings.task_run(TaskRun::Immediate),
        2 => settings.task_run(TaskRun::Cooperative),
        _ => settings,
    };
    (settings, few)
}

fn storm(seed: u64) -> Test {
    let dice = Dice::new(seed);
    let (settings, always_limited) = settings(&dice);
    let ring: Scheduler = Scheduler::build(&settings, ())?;
    let slots = free_slots(&ring);
    let faults = dice.roll(3) == 0;
    let messages = settings.pool_buffer_size as usize >= MESSAGE_HEAD + 16;
    let plan = Plan { dice: dice.clone(), always_limited, faults, messages };
    let pool = Pool::new(&ring, 3)?;
    let mut tasks: Vec<Task> = Vec::new();
    let mut spawn = |name: String, future: Pin<Box<dyn Future<Output = Test>>>| {
        let flag = Arc::new(Flag::default());
        flag.0.store(true, SeqCst);
        tasks.push(Task { name, future, flag });
    };
    for pair in 0..1 + dice.roll(3) {
        let total = || dice.roll(400_000);
        if dice.roll(2) == 0 {
            let (here, there) = block_on(&ring, tcp((*ring).clone(), dice.clone()))?;
            for (id, from, to) in [(2 * pair, &here, &there), (2 * pair + 1, &there, &here)] {
                let total = total();
                spawn(format!("write tcp {id}"), Box::pin(write_tcp(plan.clone(), from.clone(), id, total)));
                spawn(format!("read tcp {id}"), Box::pin(read_tcp(plan.clone(), to.clone(), pool.clone(), id, total)));
            }
        } else {
            let (here, there) = UnixStream::pair(&ring)?;
            small_buffers(&here, &dice);
            small_buffers(&there, &dice);
            for (id, from, to) in [(2 * pair, &here, &there), (2 * pair + 1, &there, &here)] {
                let total = total();
                spawn(format!("write unix {id}"), Box::pin(write_unix(plan.clone(), from.clone(), id, total)));
                spawn(format!("read unix {id}"), Box::pin(read_unix(plan.clone(), to.clone(), pool.clone(), id, total)));
            }
        }
    }
    let (senders, count) = (dice.roll(4), 1 + dice.roll(300));
    if senders > 0 {
        let to = UnixAddress::from_abstract_name(format!("gk-net-storm-{}-{seed}", std::process::id()))?;
        let receiver = UnixDatagram::bind_addr(&ring, &to, &SocketOptions::new())?;
        spawn("receive messages".into(), Box::pin(receive_messages(plan.clone(), receiver, pool.clone(), senders, count)));
        for id in 0..senders {
            let sender = UnixDatagram::unbound(&ring)?;
            spawn(format!("send messages {id}"), Box::pin(send_messages(plan.clone(), sender, to.clone(), id, count)));
        }
    }
    if !always_limited {
        for _ in 0..dice.roll(3) {
            let task = change_ones_mind(plan.clone(), (*ring).clone(), pool.clone(), 1 + dice.roll(60));
            spawn("change ones mind".into(), Box::pin(task));
        }
    }
    faults::plant(if faults { 3 + dice.roll(20) as u64 } else { 0 }, seed);
    let start = Instant::now();
    while !tasks.is_empty() {
        let names = || tasks.iter().map(|task| &task.name[..]).collect::<Vec<_>>();
        assert!(start.elapsed() < Duration::from_secs(20), "stuck: {:?}, {settings:?}", names());
        let woken: Vec<_> = (0..tasks.len()).filter(|&at| tasks[at].flag.0.swap(false, SeqCst)).collect();
        for &at in woken.iter().rev() {
            let waker = Waker::from(tasks[at].flag.clone());
            if let Poll::Ready(result) = tasks[at].future.as_mut().poll(&mut Context::from_waker(&waker)) {
                result.map_err(|failure| io::Error::other(format!("{}: {failure:?}", tasks[at].name)))?;
                drop(tasks.swap_remove(at));
            }
        }
        // Long enough to show a wake that is missing, and no end in itself.
        let result = if woken.is_empty() { ring.park_timeout(Duration::from_secs(5)) } else { ring.submit() };
        if let Err(error) = result
            && !(faults && nothing_done(&error))
        {
            return Err(error.into());
        }
    }
    drop(pool);
    // Every slot is free again, and the group of buffers let go.
    while free_slots(&ring) < slots || Pool::new(&ring, 3).is_err() {
        assert!(start.elapsed() < Duration::from_secs(25), "{} of {slots} slots are free, {settings:?}", free_slots(&ring));
        let _ = ring.park_timeout(Duration::from_millis(1));
    }
    let closing = Instant::now();
    drop(ring);
    faults::plant(0, 0);
    assert!(closing.elapsed() < Duration::from_secs(1), "the shutdown took {:?}", closing.elapsed());
    Ok(())
}

fn free_slots(ring: &Scheduler) -> usize {
    let open: Vec<_> = std::iter::from_fn(|| ring.open_inbox(Log::new(())).ok()).collect();
    let count = open.len();
    open.into_iter().for_each(|inbox| ring.close_inbox(inbox));
    count
}

fn open_files() -> io::Result<usize> {
    Ok(std::fs::read_dir("/proc/self/fd")?.count())
}

#[test]
fn every_byte_and_message_arrives_once_whatever_the_limits() -> Test {
    // UNWRAP: does not panic. Without the variable, or with something else in it, the usual number.
    let number = |name, usual| std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(usual);
    let (first, count) = (number("NET_FIRST", 1), number("NET_SEEDS", 60));
    let before = open_files()?;
    for seed in first..first + count {
        // Shown only if it fails.
        println!("seed {seed}");
        storm(seed)?;
    }
    assert_eq!(open_files()?, before, "files that were not closed");
    Ok(())
}
