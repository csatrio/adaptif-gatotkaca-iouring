//! A `UdpSocket` with one entry for all its messages (`udp_recv_from_multishot`). That it does what that of the standard library does:
//! `as_std.rs`.
//!
//! The setting `UDP_SEEDS` in the environment runs the random test longer, and `UDP_FIRST=<seed>` begins at a seed that failed.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;
#[path = "../../gatotkaca-iouring-core/tests/common/faults.rs"]
mod faults;

use std::{
    cell::Cell,
    io::{self, ErrorKind},
    net::UdpSocket as Std,
    os::fd::AsFd,
    pin::Pin,
    sync::{Arc, atomic::Ordering::SeqCst},
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::socket::SocketOptions;
use gatotkaca_iouring_core::ring::Handle;
use gatotkaca_iouring_scheduler::timers::timeout;
use gatotkaca_iouring_scheduler::{Extension, GkRingBuilder, Round, Scheduler, SqPoll, TaskRun};
use gatotkaca_iouring_streams::{Pool, net::UdpSocket};

const LONG: Duration = Duration::from_secs(5);

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

fn settings() -> GkRingBuilder {
    GkRingBuilder::new().entries(16).udp_recv_from_multishot(true)
}

/// A ring, a socket of it, and one that sends to that.
fn open(settings: &GkRingBuilder) -> Test<(Scheduler, UdpSocket, Std)> {
    let ring = Scheduler::build(settings, ())?;
    let (server, client) = pair(&ring)?;
    Ok((ring, server, client))
}

fn pair(ring: &Handle) -> io::Result<(UdpSocket, Std)> {
    let (server, client) = (UdpSocket::bind(ring, "127.0.0.1:0", &SocketOptions::new())?, Std::bind("127.0.0.1:0")?);
    client.connect(server.local_addr()?)?;
    Ok((server, client))
}

async fn byte(server: &UdpSocket) -> io::Result<u8> {
    let (result, bytes) = server.recv(Vec::with_capacity(8)).await;
    assert_eq!(result?, 1);
    Ok(bytes[0])
}

/// Drive the ring until nothing comes for a moment.
fn settle<X: Extension>(ring: &Scheduler<X>) -> Test {
    for _ in 0..5 {
        ring.park_timeout(ms(3))?;
    }
    Ok(())
}

/// How many messages the kernel still has, which are taken by this.
fn left(server: &UdpSocket) -> Test<usize> {
    let other = Std::from(server.as_fd().try_clone_to_owned()?);
    other.set_nonblocking(true)?;
    let count = std::iter::from_fn(|| other.recv(&mut [0; 8]).ok()).count();
    other.set_nonblocking(false)?;
    Ok(count)
}

/// A task that is polled by hand.
struct Task<F> {
    future: Pin<Box<F>>,
    flag: Arc<Flag>,
}

impl<F: Future> Task<F> {
    /// It is polled once, and has to wait.
    fn new(future: F) -> Self {
        let mut this = Self { future: Box::pin(future), flag: Arc::default() };
        assert!(this.poll().is_pending());
        this
    }

    fn poll(&mut self) -> Poll<F::Output> {
        self.flag.0.store(false, SeqCst);
        self.future.as_mut().poll(&mut Context::from_waker(&Waker::from(self.flag.clone())))
    }

    fn is_woken(&self) -> bool {
        self.flag.0.load(SeqCst)
    }
}

/// Counts what completed.
#[derive(Default)]
struct Count(Cell<usize>);

impl Extension for Count {
    fn after_reap(&self, _ring: &Handle, round: Round) {
        self.0.set(self.0.get() + round.completions);
    }
}

#[test]
fn it_runs_only_if_it_is_asked_for_and_takes_one_entry() -> Test {
    for multishot in [false, true] {
        let ring = Scheduler::build(&settings().udp_recv_from_multishot(multishot), Count::default())?;
        let (server, client) = pair(&ring)?;
        for n in 0..5 {
            client.send(&[n])?;
        }
        settle(&ring)?;
        assert_eq!(ring.extension().0.get(), 0, "not before the first receive");
        assert_eq!(block_on(&ring, byte(&server))?, 0);
        settle(&ring)?;
        assert_eq!((ring.extension().0.get(), left(&server)?), if multishot { (5, 0) } else { (1, 4) });
    }
    Ok(())
}

#[test]
fn every_way_to_receive_takes_what_waits_in_order() -> Test {
    for settings in [
        settings(),
        settings().task_run(TaskRun::Immediate),
        settings().sq_poll(SqPoll::On { idle: ms(1) }),
        // The entry ends each time the queue is full, or there is no buffer.
        settings().entries(4).completions(4),
        settings().pool_buffers(1),
        settings().pool_ready(1),
        settings().udp_recv_from_ahead(0),
        settings().udp_recv_from_ahead(3),
    ] {
        let (ring, server, client) = open(&settings)?;
        block_on(&ring, async {
            for _ in 0..3 {
                for n in 0..60u8 {
                    client.send(&vec![n; usize::from(n % 7)])?;
                }
                for n in 0..60u8 {
                    let text = vec![n; usize::from(n % 7)];
                    let cut = &text[..text.len().min(4)];
                    let from = client.local_addr()?;
                    for _ in 0..n % 3 {
                        let (result, bytes) = server.peek_from(Vec::with_capacity(4)).await;
                        assert_eq!((result?, &bytes[..]), ((cut.len(), from), cut), "{settings:?}");
                        let (result, bytes) = server.peek(vec![9; 10]).await;
                        assert_eq!((result?, &bytes), (text.len(), &text), "{settings:?}");
                    }
                    if n % 2 == 0 {
                        let (result, bytes) = server.recv_from(Vec::with_capacity(4)).await;
                        assert_eq!((result?, &bytes[..]), ((cut.len(), from), cut), "{settings:?}");
                    } else {
                        let (result, bytes) = server.recv(vec![9; 10]).await;
                        assert_eq!((result?, &bytes), (text.len(), &text), "{settings:?}");
                    }
                }
            }
            Test::Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn only_the_buffer_of_the_caller_cuts_a_message() -> Test {
    // The buffers of a pool are smaller.
    let (ring, server, client) = open(&settings().pool_buffer_size(100))?;
    // The longest that IPv4 has.
    let longest: Vec<u8> = (0..65_507u32).map(|n| (n ^ n >> 8) as u8).collect();
    for _ in 0..40 {
        client.send(&longest)?;
        let (result, bytes) = block_on(&ring, server.recv_from(Vec::with_capacity(70_000)));
        assert_eq!(result?.0, longest.len());
        assert!(bytes == longest);
    }
    Ok(())
}

#[test]
fn nothing_is_lost_by_giving_up() -> Test {
    let (ring, server, client) = open(&settings())?;
    drop(Task::new(byte(&server)));
    client.send(&[1])?;
    settle(&ring)?;
    let task = Task::new(async {
        byte(&server).await?;
        byte(&server).await
    });
    client.send(&[2])?;
    settle(&ring)?;
    assert!(task.is_woken());
    drop(task);
    block_on(&ring, async {
        assert_eq!(byte(&server).await?, 2);
        assert_eq!(kind(timeout(&*ring, ms(5), byte(&server)).await), Some(ErrorKind::TimedOut));
        server.set_read_timeout(Some(ms(5)))?;
        let (result, buf) = server.recv_from(Vec::with_capacity(77)).await;
        assert_eq!((kind(result), buf.capacity()), (Some(ErrorKind::WouldBlock), 77), "the buffer comes back");
        client.send(&[3])?;
        assert_eq!(byte(&server).await?, 3);
        Test::Ok(())
    })
}

#[test]
fn a_socket_that_is_not_asked_stops() -> Test {
    for ahead in [1, 4] {
        let (ring, server, client) = open(&settings().udp_recv_from_ahead(ahead))?;
        client.send(&[0])?;
        block_on(&ring, byte(&server))?;
        // One after the other, so that the kernel does not take them all before it hears that it is to stop.
        for n in 1..20 {
            client.send(&[n])?;
            ring.park_timeout(ms(2))?;
        }
        let kept = 19 - left(&server)? as u32;
        assert!((ahead - 1..=ahead + 2).contains(&kept), "{kept} for {ahead}");
        for n in 1..=kept {
            assert_eq!(u32::from(block_on(&ring, byte(&server))?), n);
        }
        client.send(&[99])?;
        assert_eq!(block_on(&ring, byte(&server))?, 99, "it goes on");
    }
    Ok(())
}

#[test]
fn each_task_that_waits_gets_one_and_a_peek_wakes_the_next() -> Test {
    let (ring, server, client) = open(&settings())?;
    let peek = async || server.peek(vec![0]).await.0;
    let mut first = Task::new(peek());
    let mut others: Vec<_> = (0..3).map(|_| Task::new(byte(&server))).collect();
    client.send(&[1])?;
    settle(&ring)?;
    assert_eq!((first.is_woken(), others.iter().any(Task::is_woken)), (true, false));
    assert!(first.poll().is_ready());
    drop(first);
    assert_eq!(others.iter().map(Task::is_woken).collect::<Vec<_>>(), [true, false, false], "it is still there");
    // It goes before it takes it, and the next has to hear of it.
    drop(others.remove(0));
    assert_eq!(others.iter().map(Task::is_woken).collect::<Vec<_>>(), [true, false]);
    assert!(matches!(others[0].poll(), Poll::Ready(Ok(1))));
    // An empty one ends the entry, and the last starts another.
    drop(others.remove(0));
    client.send(&[])?;
    settle(&ring)?;
    let mut empty = Task { future: Box::pin(server.recv(Vec::with_capacity(8))), flag: Arc::default() };
    assert!(matches!(empty.poll(), Poll::Ready((Ok(0), _))));
    drop(empty);
    settle(&ring)?;
    if others[0].is_woken() {
        assert!(others[0].poll().is_pending());
    }
    client.send(&[2])?;
    settle(&ring)?;
    assert!(others[0].is_woken() && matches!(others[0].poll(), Poll::Ready(Ok(2))));
    Ok(())
}

#[test]
fn a_socket_goes_on_while_another_holds_every_buffer() -> Test {
    let (ring, greedy, to_greedy) = open(&settings().pool_buffers(2))?;
    let (other, to_other) = pair(&ring)?;
    drop(Task::new(byte(&greedy)));
    for n in 0..6 {
        to_greedy.send(&[n])?;
    }
    settle(&ring)?;
    block_on(&ring, async {
        for n in 0..6 {
            to_other.send(&[n])?;
            assert_eq!(timeout(&*ring, LONG, byte(&other)).await??, n);
        }
        for n in 0..6 {
            assert_eq!(byte(&greedy).await?, n);
        }
        Test::Ok(())
    })
}

#[test]
fn more_buffers_are_ready_each_time_there_were_too_few() -> Test {
    let ring = Scheduler::build(&settings().pool_ready(1).entries(64), Count::default())?;
    let (server, client) = pair(&ring)?;
    let mut rounds = Vec::new();
    for _ in 0..40 {
        for n in 0..20 {
            client.send(&[n])?;
        }
        let before = ring.extension().0.get();
        for n in 0..20 {
            assert_eq!(block_on(&ring, byte(&server))?, n);
        }
        rounds.push(ring.extension().0.get() - before);
    }
    // First the entry ends again and again for want of one, and then there is a completion for each message and no more.
    assert!(rounds[0] > 20 && rounds[39] == 20, "{rounds:?}");
    Ok(())
}

#[test]
fn without_a_slot_it_waits_for_one() -> Test {
    let (ring, server, client) = open(&settings().entries(2).completions(2).timer_slot(false))?;
    let mut hours = vec![ring.start(Hour::new()), ring.start(Hour::new())];
    ring.submit()?;
    let mut task = Task::new(byte(&server));
    client.send(&[1])?;
    settle(&ring)?;
    assert!(task.poll().is_pending());
    hours.pop();
    let start = Instant::now();
    loop {
        assert!(start.elapsed() < LONG);
        ring.park_timeout(ms(20))?;
        if task.is_woken()
            && let Poll::Ready(result) = task.poll()
        {
            assert_eq!(result?, 1);
            break;
        }
    }
    Ok(())
}

#[test]
fn an_error_waits_for_the_next_receive_whoever_asks() -> Test {
    for non_blocking in [false, true] {
        let (ring, server, _) = open(&settings())?;
        let gone = Std::bind("127.0.0.1:0")?.local_addr()?;
        server.connect(gone)?;
        drop(Task::new(byte(&server)));
        block_on(&ring, server.send("x")).0?;
        settle(&ring)?;
        server.set_nonblocking(non_blocking)?;
        assert_eq!(kind(block_on(&ring, byte(&server))), Some(ErrorKind::ConnectionRefused));
        let friend = Std::bind("127.0.0.1:0")?;
        server.connect(friend.local_addr()?)?;
        friend.send_to(&[1], server.local_addr()?)?;
        assert_eq!(block_on(&ring, byte(&server))?, 1, "and it goes on");
    }
    Ok(())
}

/// As the kernel would tell it, had the entry not taken it.
#[test]
fn an_error_that_waits_is_told_by_take_error_and_not_lost_on_the_way_back() -> Test {
    let (ring, server, _) = open(&settings())?;
    let gone = Std::bind("127.0.0.1:0")?.local_addr()?;
    server.connect(gone)?;
    let fail = || {
        drop(Task::new(byte(&server)));
        block_on(&ring, server.send("x")).0?;
        settle(&ring)
    };
    fail()?;
    let told = |error: Option<io::Error>| error.map(|error| error.kind());
    assert_eq!(told(server.clone().take_error()?), Some(ErrorKind::ConnectionRefused));
    assert_eq!(told(server.take_error()?), None, "once");
    // Without the entry it comes from the kernel.
    block_on(&ring, server.send("x")).0?;
    assert_eq!(told(server.take_error()?), Some(ErrorKind::ConnectionRefused));
    fail()?;
    let Err(server) = server.into_std() else { panic!("an error waits") };
    assert_eq!(told(server.take_error()?), Some(ErrorKind::ConnectionRefused));
    assert!(server.into_std().is_ok());
    Ok(())
}

/// Then nothing tells of the end of the entry. A call would wait for it for ever.
#[test]
fn after_a_shutdown_that_did_not_wait_a_receive_says_that_the_ring_is_closed() -> Test {
    let (ring, server, _client) = open(&settings().shutdown_wait(Duration::ZERO))?;
    drop(Task::new(byte(&server)));
    settle(&ring)?;
    drop(ring);
    for _ in 0..2 {
        let Poll::Ready(result) = poll_once(&mut Box::pin(byte(&server)).as_mut()) else { panic!("it would wait for ever") };
        assert_eq!(kind(result), Some(ErrorKind::NotConnected));
    }
    Ok(())
}

#[test]
fn it_goes_back_to_the_standard_library_without_losing_one() -> Test {
    let (ring, server, client) = open(&settings())?;
    client.send(&[0])?;
    client.send(&[1])?;
    assert_eq!(block_on(&ring, byte(&server))?, 0);
    settle(&ring)?;
    let Err(server) = server.into_std() else { panic!("a message waits") };
    settle(&ring)?;
    client.send(&[2])?;
    settle(&ring)?;
    let other = server.try_clone()?;
    drop(server);
    other.set_nonblocking(true)?;
    assert_eq!(block_on(&ring, byte(&other))?, 1);
    let Ok(std) = other.into_std() else { panic!("there is nothing left") };
    std.set_nonblocking(false)?;
    let mut bytes = [0; 4];
    assert_eq!((std.recv(&mut bytes)?, bytes[0]), (1, 2), "it was stopped");
    // One that never received has nothing to stop.
    assert!(UdpSocket::from_std(&ring, std)?.into_std().is_ok());
    Ok(())
}

#[test]
fn the_sockets_of_a_ring_share_buffers_which_go_with_the_last() -> Test {
    let (ring, one, to_one) = open(&settings())?;
    // Whoever has the number already keeps it.
    let last = Pool::new(&ring, u16::MAX)?;
    let taken = |id| Pool::new(&ring, id).is_err();
    let (two, to_two) = pair(&ring)?;
    // Another ring of the thread has its own.
    let (other, three, to_three) = open(&settings())?;
    for (ring, socket, client) in [(&ring, &one, &to_one), (&ring, &two, &to_two), (&other, &three, &to_three)] {
        client.send(&[7])?;
        assert_eq!(block_on(ring, byte(socket))?, 7);
    }
    assert_eq!((taken(u16::MAX), taken(u16::MAX - 1), taken(u16::MAX - 2)), (true, true, false));
    assert!(Pool::new(&other, u16::MAX).is_err() && Pool::new(&other, u16::MAX - 1).is_ok());
    drop(one);
    settle(&ring)?;
    assert!(taken(u16::MAX - 1));
    // With a message that nobody took.
    to_two.send(&[8])?;
    settle(&ring)?;
    let address = two.local_addr()?;
    drop(two);
    settle(&ring)?;
    assert!(!taken(u16::MAX - 1));
    assert!(Std::bind(address).is_ok(), "and the port is free");
    drop(last);
    // The ring goes before the socket.
    drop(Task::new(byte(&three)));
    drop(other);
    let mut late = Box::pin(byte(&three));
    let Poll::Ready(result) = poll_once(&mut late) else { panic!("it would wait for ever") };
    assert_eq!(kind(result), Some(ErrorKind::NotConnected));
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

/// The message `number` of the socket `id`.
fn message(id: usize, number: usize) -> Vec<u8> {
    let len = 2 + (id * 31 + number * 17) % 900;
    let mut bytes = vec![(id + number) as u8; len];
    (bytes[0], bytes[1]) = (id as u8, number as u8);
    bytes
}

/// What a task did: the number of a message it took, or `None` if it only looked at one.
type Receive = Pin<Box<dyn Future<Output = Test<Option<usize>>>>>;

async fn receive(server: UdpSocket, id: usize, way: usize, room: usize) -> Test<Option<usize>> {
    let buf = Vec::with_capacity(room);
    let (result, bytes) = match way {
        0 => server.peek(buf).await,
        1 => {
            let (result, buf) = server.peek_from(buf).await;
            (result.map(|(len, _)| len), buf)
        }
        2 => server.recv(buf).await,
        _ => {
            let (result, buf) = server.recv_from(buf).await;
            (result.map(|(len, _)| len), buf)
        }
    };
    let len = result?;
    assert_eq!((bytes.len(), usize::from(bytes[0])), (len, id));
    let number = usize::from(bytes[1]);
    let sent = message(id, number);
    assert!(bytes == sent[..sent.len().min(bytes.capacity())], "{id} {number}: {len} of {}", sent.len());
    Ok((way > 1).then_some(number))
}

/// Sockets of one ring, each with tasks that receive, look, give up and come again, while messages come and the kernel refuses at times. Each
/// message is taken once.
fn storm(seed: u64) -> Test {
    // As a `u8` tells them.
    const MESSAGES: usize = 200;
    let dice = Dice(Cell::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1));
    // Then no receive is an ordinary one, which can lose a message as it is dropped.
    let may_drop = dice.roll(2) == 0;
    let entries = if may_drop { 64 } else { 4 << dice.roll(3) };
    let settings = settings()
        .entries(entries)
        .completions(entries << dice.roll(3))
        .udp_recv_from_ahead([0, 1, 3, 10, 128][dice.roll(5)])
        .pool_buffers(if may_drop { 512 } else { 1 << dice.roll(6) })
        .pool_ready(1 + dice.roll(20) as u16)
        .full_queue_submits([1, 8][dice.roll(2)])
        .submit_all(dice.roll(2) == 0)
        .cancel_retry([Duration::from_millis(1), Duration::ZERO, Duration::from_micros(30)][dice.roll(3)])
        .shutdown_poll([Duration::from_millis(10), Duration::ZERO, Duration::from_nanos(1)][dice.roll(3)])
        .stop_idle_multishot(dice.roll(4) > 0)
        .timer_slot(dice.roll(2) == 0);
    let settings = match dice.roll(5) {
        0 if !may_drop => settings.sq_poll(SqPoll::On { idle: ms(1) }),
        1 => settings.task_run(TaskRun::Immediate),
        2 => settings.task_run(TaskRun::Cooperative),
        _ => settings,
    };
    let ring: Scheduler = Scheduler::build(&settings, ())?;
    let sockets: Vec<_> = (0..1 + dice.roll(3)).map(|_| pair(&ring)).collect::<Result<_, _>>()?;
    let clones: Vec<_> = sockets.iter().map(|(server, _)| server.try_clone()).collect::<Result<_, _>>()?;
    faults::plant([0, 0, 3, 8][dice.roll(4)], seed);
    let mut tasks: Vec<(usize, usize, Receive, Arc<Flag>)> = Vec::new();
    let (mut sent, mut got) = (vec![0; sockets.len()], vec![vec![false; MESSAGES]; sockets.len()]);
    let start = Instant::now();
    loop {
        let taken: Vec<usize> = got.iter().map(|got| got.iter().filter(|got| **got).count()).collect();
        if taken.iter().all(|taken| *taken == MESSAGES) {
            break;
        }
        assert!(start.elapsed() < LONG, "seed {seed}: {taken:?} of {sent:?}, {} wait, {settings:?}", tasks.len());
        // They would keep the slots that the others need.
        tasks.retain(|task| taken[task.0] < MESSAGES);
        for id in (0..sockets.len()).filter(|id| taken[*id] < MESSAGES) {
            // Not more than the kernel keeps.
            while sent[id] < MESSAGES && sent[id] < taken[id] + 40 && dice.roll(4) > 0 {
                sockets[id].1.send(&message(id, sent[id]))?;
                sent[id] += 1;
            }
            // One that takes is always there: those that look do not.
            let takes = tasks.iter().any(|task| task.0 == id && task.1 > 1);
            if !takes || (dice.roll(3) == 0 && tasks.len() < 6) {
                let server = if dice.roll(2) == 0 { &sockets[id].0 } else { &clones[id] };
                let way = if takes { dice.roll(4) } else { 2 + dice.roll(2) };
                let future = Box::pin(receive(server.clone(), id, way, [2, 100, 1_000][dice.roll(3)]));
                tasks.push((id, way, future, Arc::new(Flag(true.into()))));
            }
        }
        if may_drop && dice.roll(4) == 0 && !tasks.is_empty() {
            // Also one that was just woken.
            drop(tasks.swap_remove(dice.roll(tasks.len())));
            continue;
        }
        let mut index = 0;
        while index < tasks.len() {
            let (id, _, future, flag) = &mut tasks[index];
            // Now and then nobody runs for a while.
            if flag.0.load(SeqCst) && dice.roll(8) > 0 {
                flag.0.store(false, SeqCst);
                if let Poll::Ready(result) = future.as_mut().poll(&mut Context::from_waker(&Waker::from(flag.clone()))) {
                    match result {
                        Ok(Some(number)) => assert!(!std::mem::replace(&mut got[*id][number], true), "seed {seed}: {id} {number} twice"),
                        Ok(None) => {}
                        // The queue of the ring is full, and it was refused.
                        Err(failure) => {
                            let text = format!("{failure:?}");
                            assert!(
                                ["WouldBlock", "ResourceBusy", "Interrupted"].iter().any(|kind| text.contains(kind)),
                                "seed {seed}: {text}"
                            );
                        }
                    }
                    drop(tasks.swap_remove(index));
                    continue;
                }
            }
            index += 1;
        }
        // A message that waits has to wake somebody: to sleep for longer than the whole time is to sleep over it.
        let idle = tasks.iter().all(|task| !task.3.0.load(SeqCst));
        let comes = (0..sockets.len())
            .any(|id| sent[id] > got[id].iter().filter(|got| **got).count() && tasks.iter().any(|task| task.0 == id && task.1 > 1));
        let limit = match (idle && comes, may_drop) {
            (true, true) => LONG * 2,
            // With few slots or buffers one socket can wait for what another holds, whose task is gone.
            (true, false) => ms(1),
            _ => Duration::ZERO,
        };
        let _ = ring.park_timeout(limit);
    }
    faults::plant(0, 0);
    drop((tasks, clones, sockets));
    while Pool::new(&ring, u16::MAX).is_err() {
        assert!(start.elapsed() < LONG, "seed {seed}: the buffers are not let go");
        ring.park_timeout(ms(1))?;
    }
    Ok(())
}

#[test]
fn every_message_is_taken_once() -> Test {
    // UNWRAP: does not panic. Without the variable, or with something else in it, the usual number.
    let asked = |name, usual| std::env::var(name).ok().and_then(|number| number.parse().ok()).unwrap_or(usual);
    let (first, count) = (asked("UDP_FIRST", 1), asked("UDP_SEEDS", 60));
    for seed in first..first + count {
        storm(seed)?;
    }
    Ok(())
}
