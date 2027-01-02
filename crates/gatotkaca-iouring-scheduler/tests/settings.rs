//! Each setting of `GkRingBuilder` changes what it says (docs/QA.md Q21).
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    io::{self, ErrorKind},
    net::{TcpListener, TcpStream},
    os::fd::AsRawFd,
    task::Poll,
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::{completion::Ends, socket::SocketOptions, work::Wait};
use gatotkaca_iouring_core::{
    advanced::register_ring_fd,
    fs, net,
    ring::{Operation, SharedFd},
};
use gatotkaca_iouring_scheduler::timers::sleep;
use gatotkaca_iouring_scheduler::{Extension, GkRingBuilder, IoPoll, Scheduler, SqPoll, TaskRun};
use gatotkaca_iouring_streams::{Pool, read_file};
use io_uring::{
    opcode,
    squeue::{Entry, Flags},
    types::{Fd, Timespec},
};

fn build(settings: GkRingBuilder) -> io::Result<Scheduler> {
    Scheduler::build(&settings, ())
}

fn timed(f: impl FnOnce()) -> Duration {
    let start = Instant::now();
    f();
    start.elapsed()
}

/// A timer that is never cancelled, so that a shutdown has something to wait for.
struct Stubborn(Box<Timespec>);

// SAFETY: the time is on the heap and lives as long as the value.
unsafe impl Operation for Stubborn {
    type Output = io::Result<u32>;
    const CANCEL_ON_DROP: bool = false;

    fn entry(&mut self) -> Entry {
        opcode::Timeout::new(&*self.0).build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        result
    }
}

fn stubborn(millis: u32) -> Stubborn {
    Stubborn(Box::new(Timespec::new().nsec(millis * 1_000_000)))
}

#[test]
fn every_task_run_drives_operations_and_messages() -> Test {
    for task_run in [TaskRun::Deferred, TaskRun::Cooperative, TaskRun::Immediate] {
        let ring = build(GkRingBuilder::new().entries(4).completions(8).task_run(task_run))?;
        let ops: Vec<_> = (0..100).map(|_| ring.start(Nop)).collect();
        block_on(&ring, async {
            for op in ops {
                assert_eq!(op.await?, 0, "{task_run:?}");
            }
            Test::Ok(())
        })?;
        let start = Instant::now();
        assert!(block_on(&ring, ring.start(stubborn(20))).is_err_and(|error| error.raw_os_error() == Some(libc::ETIME)));
        assert!(start.elapsed() >= Duration::from_millis(20));
        let (there, owner) = (Scheduler::new(4)?, Log::new(()));
        let inbox = ring.open_inbox(owner.clone())?;
        block_on(&there, there.start(Message { ring: ring.as_raw_fd(), user_data: inbox.user_data() }))?;
        owner.wait(&ring, 1)?;
    }
    Ok(())
}

#[test]
fn the_queue_sizes_are_those_asked_for() -> Test {
    let sizes = |settings: GkRingBuilder| {
        let ring = build(settings)?;
        // The entries that fit in one group say how large the queue is.
        let fits = |n: usize| {
            let nops = |_| opcode::Nop::new().build();
            // SAFETY: no pointers and no files; each entry has one completion.
            unsafe {
                match n {
                    8 => ring.start_entries([(); 8].map(nops), Ends::Each, Log::new(())),
                    _ => ring.start_entries([(); 9].map(nops), Ends::Each, Log::new(())),
                }
            }
            .is_ok()
        };
        io::Result::Ok((fits(8), fits(9)))
    };
    assert_eq!(sizes(GkRingBuilder::new().entries(8))?, (true, false));
    assert_eq!(sizes(GkRingBuilder::new().entries(16))?, (true, true));
    // More entries bring more completions with them, and never fewer than were asked for.
    let queues = |settings: GkRingBuilder| (settings.entries, settings.completions);
    assert_eq!(queues(GkRingBuilder::new()), (1024, 2048));
    assert_eq!(queues(GkRingBuilder::new().entries(4)), (4, 2048));
    assert_eq!(queues(GkRingBuilder::new().entries(4096)), (4096, 8192));
    assert_eq!(queues(GkRingBuilder::new().completions(50_000).entries(4096)), (4096, 50_000));
    assert_eq!(queues(GkRingBuilder::new().entries(16).completions(16)), (16, 16));
    // As large as the kernel has them, and one more. It wants each queue in one piece of memory, and can find none that large while
    // there is plenty: that is no answer about the size (docs/GOTCHAS.md).
    assert_eq!(queues(GkRingBuilder::new().entries(32_768)), (32_768, 65_536));
    let refused = |entries| errno(build(GkRingBuilder::new().entries(entries)));
    assert!(matches!(refused(32_768), None | Some(libc::ENOMEM)));
    assert_eq!(refused(32_769), Some(libc::EINVAL));
    // The kernel refuses a completion queue smaller than the submission queue.
    assert!(Scheduler::build(&GkRingBuilder::new().entries(16).completions(4), ()).is_err());
    Ok(())
}

#[test]
fn a_full_queue_is_submitted_only_as_often_as_allowed() -> Test {
    let ring = build(GkRingBuilder::new().entries(1).full_queue_submits(0))?;
    let _first = ring.start(Nop);
    let Poll::Ready(refused) = poll_once(&mut ring.start(Nop)) else { panic!("not refused") };
    assert_eq!(errno(refused), Some(libc::EBUSY));
    ring.submit()?;
    assert!(poll_once(&mut ring.start(Nop)).is_pending(), "there is room again");

    let ring = build(GkRingBuilder::new().entries(1).full_queue_submits(1))?;
    let _first = ring.start(Nop);
    assert!(poll_once(&mut ring.start(Nop)).is_pending());
    Ok(())
}

#[test]
fn the_completions_say_how_much_can_be_open() -> Test {
    // The kernel rounds three up to four.
    let ring = build(GkRingBuilder::new().entries(2).completions(3).timer_slot(false))?;
    let (_a, b) = (ring.start(Nop), ring.start(Nop));
    let inboxes = [ring.open_inbox(Log::new(()))?, ring.open_inbox(Log::new(()))?];
    assert_eq!(kind(ring.open_inbox(Log::new(()))), Some(ErrorKind::OutOfMemory));
    // SAFETY: no pointers and no file; the entry has one completion.
    let refused = unsafe { ring.start_entries([opcode::Nop::new().build()], Ends::Each, Log::new(())) };
    assert_eq!(kind(refused), Some(ErrorKind::OutOfMemory));
    let mut waits = ring.start(Nop);
    assert!(poll_once(&mut waits).is_pending(), "an operation waits instead");
    drop(waits);
    block_on(&ring, b)?;
    let again = ring.open_inbox(Log::new(()))?;
    assert_ne!(again, inboxes[0]);
    ring.close_inbox(inboxes[0]);
    assert_eq!(block_on(&ring, ring.start(Nop))?, 0);
    Ok(())
}

#[test]
fn a_slot_is_kept_for_timers_if_there_is_one_to_spare() -> Test {
    let slots = |settings: GkRingBuilder| {
        let ring = build(settings)?;
        let inboxes = std::iter::from_fn(|| ring.open_inbox(Log::new(())).ok()).count();
        // Without a slot left, and whether or not there was one for them, timers work.
        let start = Instant::now();
        block_on(&ring, sleep(&*ring, Duration::from_millis(3)))?;
        assert!(start.elapsed() >= Duration::from_millis(3));
        Test::Ok(inboxes)
    };
    let new = || GkRingBuilder::new().entries(1).completions(4);
    assert_eq!((slots(new())?, slots(new().timer_slot(false))?), (3, 4));
    assert_eq!(slots(new().completions(1))?, 1, "the only one is for operations");
    assert_eq!(slots(new().sq_poll(SqPoll::On { idle: Duration::from_millis(1) }))?, 4);
    assert_eq!(slots(new().io_poll(IoPoll::Spin))?, 4);
    for task_run in [TaskRun::Immediate, TaskRun::Cooperative] {
        assert_eq!(slots(new().task_run(task_run))?, 4);
    }
    Ok(())
}

#[test]
fn a_timer_is_late_by_up_to_a_tick() -> Test {
    // The first tick began with the ring, a moment before the time is taken.
    for (tick, at_least) in [(Duration::from_millis(80), 60), (Duration::ZERO, 1), (Duration::from_micros(50), 1)] {
        let ring = build(GkRingBuilder::new().timer_tick(tick))?;
        let start = Instant::now();
        block_on(&ring, sleep(&*ring, Duration::from_millis(1)))?;
        assert!((at_least..at_least + 100).contains(&(start.elapsed().as_millis() as u64)), "{tick:?}: {:?}", start.elapsed());
    }
    Ok(())
}

#[test]
fn rings_register_themselves_while_there_is_a_place_and_work_without_one() -> Test {
    /// How many a thread has.
    const PLACES: usize = 16;
    // On a thread of its own, as the places are.
    join(std::thread::spawn(|| {
        let new = || GkRingBuilder::new().entries(4);
        // One that does not register takes no place.
        let off = build(new().register_ring_fd(false))?;
        for round in 0..2 {
            let rings: Vec<_> = (0..PLACES + 2).map(|_| build(new())).collect::<Result<_, _>>()?;
            for (number, ring) in rings.iter().chain([&off]).enumerate() {
                assert_eq!(block_on(ring, ring.start(Nop))?, 0);
                let expected = if number < PLACES { libc::EEXIST } else { libc::EBUSY };
                assert_eq!(errno(register_ring_fd(ring)), Some(expected), "round {round}, ring {number}");
            }
        }
        // All are closed: there is a place, and it had none.
        register_ring_fd(&off)?;
        Ok(())
    }))?
}

/// An entry the kernel refuses while it is submitted.
fn refused() -> Entry {
    opcode::Read::new(Fd(-1), std::ptr::null_mut(), 0).build().personality(u16::MAX)
}

#[test]
fn submit_all_decides_what_happens_behind_a_refused_entry() -> Test {
    for submit_all in [true, false] {
        let ring = build(GkRingBuilder::new().submit_all(submit_all))?;
        let owner = Log::new(());
        // SAFETY: the entry is refused before its pointer is looked at, and has one completion.
        unsafe { ring.start_entries([refused()], Ends::Each, owner.clone()) }?;
        let mut behind = ring.start(Nop);
        assert!(poll_once(&mut behind).is_pending());
        ring.submit()?;
        assert_eq!(owner.seen(), [(0, -libc::EINVAL, true)]);
        assert_eq!(poll_once(&mut behind).is_ready(), submit_all);
        ring.submit()?;
        assert!(submit_all || poll_once(&mut behind).is_ready(), "it goes with the next submit");
    }
    Ok(())
}

#[test]
fn files_and_connections_are_closed_on_exec_unless_told_otherwise() -> Test {
    // SAFETY: a plain call on an open file.
    let closed_on_exec = |fd: SharedFd| unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFD) } == libc::FD_CLOEXEC;
    // The descriptor of a file and of a connection, opened with flags of the caller.
    let opened = |settings: GkRingBuilder, open_flags: i32, accept_flags: i32| {
        let ring = build(settings)?;
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let _client = TcpStream::connect(listener.local_addr()?)?;
        block_on(&ring, async {
            let options = fs::OpenOptions::new().read(true).custom_flags(open_flags);
            let file = fs::open(&ring, "/dev/null", &options).await?;
            let connection = net::accept(&ring, &SharedFd::new(listener), accept_flags).await?.0;
            io::Result::Ok((closed_on_exec(file), closed_on_exec(connection)))
        })
    };
    let new = GkRingBuilder::new;
    assert_eq!(opened(new(), 0, 0)?, (true, true));
    assert_eq!(opened(new().open_close_on_exec(false), 0, 0)?, (false, true));
    assert_eq!(opened(new().accept_close_on_exec(false), 0, 0)?, (true, false));
    // Off means that the caller decides.
    let off = new().open_close_on_exec(false).accept_close_on_exec(false);
    assert_eq!(opened(off, libc::O_CLOEXEC, libc::SOCK_CLOEXEC)?, (true, true));
    Ok(())
}

#[test]
fn the_defaults_are_the_safe_choice_and_sending_works_without_it() -> Test {
    let settings = GkRingBuilder::new();
    assert!(settings.open_close_on_exec && settings.accept_close_on_exec && settings.send_no_signal);
    let ring = build(settings.send_no_signal(false))?;
    let (client, server) = tcp_pair()?;
    let server = SharedFd::new(server);
    assert_eq!(block_on(&ring, net::send(&ring, &server, "ping", 0)).0?, 4);
    drop(client);
    // The peer's answer that it is gone can take a moment.
    for _ in 0..100 {
        let (result, _) = block_on(&ring, net::send(&ring, &server, "x", 0));
        if errno(result) == Some(libc::EPIPE) {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    Err(Failure::missing("EPIPE"))
}

/// Leaves everything at its default.
struct Plain;
impl Extension for Plain {}

/// Doubles the completions to wait for.
struct Doubles;
impl Extension for Doubles {
    fn wait(&self, configured: Wait) -> Wait {
        Wait { completions: configured.completions * 2, ..configured }
    }
}

#[test]
fn the_wait_is_the_configured_one_and_an_extension_may_change_it() -> Test {
    fn park<X: Extension + 'static>(extension: X, ready: usize) -> io::Result<Duration> {
        let settings = GkRingBuilder::new().wait(Wait { completions: 2, at_most: Duration::ZERO });
        let ring = Scheduler::build(&settings, extension)?;
        let _nops: Vec<_> = (0..ready).map(|_| ring.start(Nop)).collect();
        let start = Instant::now();
        ring.park_timeout(Duration::from_millis(100))?;
        Ok(start.elapsed())
    }
    let (at_once, slept) = (|time| time < Duration::from_millis(90), |time| time >= Duration::from_millis(100));
    assert!(slept(park((), 1)?) && at_once(park((), 2)?));
    assert!(slept(park((Plain, Plain), 1)?) && at_once(park((Plain, Plain), 2)?));
    // Of two, both are asked.
    for time in [park((Doubles, Plain), 3)?, park((Plain, Doubles), 3)?, park((Doubles, Doubles), 7)?] {
        assert!(slept(time));
    }
    assert!(at_once(park((Doubles, Doubles), 8)?));
    Ok(())
}

#[test]
fn a_wait_for_several_ends_with_one_after_a_while_and_with_the_time() -> Test {
    let ms = Duration::from_millis;
    for (timeout, least, most) in [(ms(2000), ms(60), ms(1000)), (ms(10), ms(10), ms(55))] {
        let ring = build(GkRingBuilder::new().wait(Wait { completions: 5, at_most: ms(60) }))?;
        let _nop = ring.start(Nop);
        let start = Instant::now();
        ring.park_timeout(timeout)?;
        let slept = start.elapsed();
        assert!(slept >= least && slept < most, "{slept:?} of {timeout:?}");
    }
    Ok(())
}

/// With hard links a cancel ends only the entry that runs, and the next one begins: each takes a try of its own.
#[test]
fn a_cancel_that_did_not_end_a_chain_is_tried_again_after_a_while() -> Test {
    static HOUR: Timespec = Timespec::new().sec(3600);
    for (retry, ends) in [(Duration::from_millis(20), true), (Duration::MAX, false)] {
        let ring = build(GkRingBuilder::new().cancel_retry(retry))?;
        let hour = |flags| opcode::Timeout::new(&raw const HOUR).build().flags(flags);
        let (hard, last) = (Flags::IO_HARDLINK, Flags::empty());
        let log = Log::new(());
        // SAFETY: the time is static.
        let token = unsafe { ring.start_entries([hour(hard), hour(hard), hour(hard), hour(hard), hour(last)], Ends::Each, log.clone()) }?;
        ring.submit()?;
        ring.cancel(token)?;
        let start = Instant::now();
        while log.seen().len() < 5 && start.elapsed() < Duration::from_millis(300) {
            ring.park_timeout(Duration::from_millis(300))?;
        }
        assert_eq!(log.seen().len() == 5, ends, "{retry:?}: {:?}", log.seen());
        assert!(start.elapsed() >= Duration::from_millis(40), "the second try is at once, those behind it are not");
        while log.seen().len() < 5 {
            ring.cancel(token)?;
            ring.submit()?;
        }
    }
    Ok(())
}

#[test]
fn the_shutdown_waits_as_long_as_it_is_told() -> Test {
    // Without time, what is in flight is left to the kernel, and its future never ends.
    let ring = build(GkRingBuilder::new().shutdown_wait(Duration::ZERO))?;
    let mut op = ring.start(stubborn(300));
    ring.submit()?;
    assert!(timed(|| drop(ring)) < Duration::from_millis(200));
    assert!(poll_once(&mut op).is_pending());

    // With all the time there is, and with a sleep that is longer than the operation.
    for settings in [GkRingBuilder::new().shutdown_wait(Duration::MAX), GkRingBuilder::new().shutdown_poll(Duration::MAX)] {
        let ring = build(settings)?;
        let mut op = ring.start(stubborn(50));
        ring.submit()?;
        drop(ring);
        assert!(poll_once(&mut op).is_ready());
    }
    Ok(())
}

#[test]
fn one_builder_serves_many_rings() -> Test {
    let settings = GkRingBuilder::new().entries(8);
    let rings: Vec<_> = (0..3).map(|_| Scheduler::build(&settings, ())).collect::<Result<_, _>>()?;
    assert!(rings.iter().all(|ring| block_on(ring, ring.start(Nop)).is_ok()));
    Ok(())
}

#[test]
fn a_file_comes_in_chunks_of_the_size_that_was_set() -> Test {
    let content = std::fs::read("Cargo.toml")?;
    for size in [64, 0] {
        let ring = build(GkRingBuilder::new().file_chunk(size))?;
        let file = SharedFd::new(std::fs::File::open("Cargo.toml")?);
        let mut chunks = read_file(&ring, &file, ..);
        let first = block_on(&ring, async { chunks.next().await.map(|chunk| chunk.map(|chunk| chunk.split())) })?;
        assert_eq!(first.as_deref(), Some(&content[..size.max(1) as usize]));
    }
    Ok(())
}

#[test]
fn a_pool_has_the_buffers_that_were_set() -> Test {
    for (count, ready, size) in [(1, 9, 8), (4, 4, 3), (64, 2, 3), (64, 0, 3)] {
        let ring = build(GkRingBuilder::new().pool_buffers(count).pool_ready(ready).pool_buffer_size(size))?;
        let (reader, mut writer) = pipe()?;
        let mut chunks = Pool::new(&ring, 0)?.read(&SharedFd::new(std::os::fd::OwnedFd::from(reader)));
        assert!(poll_once(&mut std::pin::pin!(chunks.next())).is_pending());
        std::io::Write::write_all(&mut writer, &[7; 100])?;
        ring.park_timeout(Duration::from_millis(20))?;
        // All that came at once was in the pool; the next needs memory of its own, for which the ring has to be driven.
        let at_once = ready.clamp(1, count);
        for number in 0..=at_once {
            match poll_once(&mut std::pin::pin!(chunks.next())) {
                Poll::Ready(chunk) => assert_eq!((chunk?.map(|chunk| chunk.len()), number < at_once), (Some(size as usize), true)),
                Poll::Pending => assert_eq!(number, at_once),
            }
        }
    }
    let refused = build(GkRingBuilder::new().pool_buffers(3))?;
    assert_eq!(kind(Pool::new(&refused, 0)), Some(ErrorKind::InvalidInput));
    Ok(())
}

#[test]
fn a_listener_accepts_ahead_only_if_it_is_told_and_only_so_many() -> Test {
    let accepted = |settings: GkRingBuilder| {
        let ring = build(settings)?;
        let listener = gatotkaca_iouring_streams::net::TcpListener::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
        let mut clients = vec![TcpStream::connect(listener.local_addr()?)?];
        block_on(&ring, listener.accept())?;
        for _ in 0..12 {
            clients.push(TcpStream::connect(listener.local_addr()?)?);
            ring.park_timeout(Duration::from_millis(1))?;
        }
        // Those that were not accepted are still there for others.
        listener.set_nonblocking(true)?;
        let other = std::net::TcpListener::from(std::os::fd::AsFd::as_fd(&listener).try_clone_to_owned()?);
        Test::Ok(12 - std::iter::from_fn(|| other.accept().ok()).count())
    };
    let new = GkRingBuilder::new;
    assert_eq!(accepted(new())?, 0);
    assert_eq!(accepted(new().accept_multishot(true))?, 12);
    let few = accepted(new().accept_multishot(true).accept_ahead(4))?;
    assert!((4..=6).contains(&few), "{few}");
    // A Unix listener too.
    let place = <std::os::unix::net::SocketAddr as std::os::linux::net::SocketAddrExt>::from_abstract_name(format!(
        "gk-settings-{}",
        std::process::id()
    ))?;
    for (settings, left) in [(new(), 2), (new().accept_multishot(true), 0)] {
        let ring = build(settings)?;
        let listener = gatotkaca_iouring_streams::net::UnixListener::bind_addr(&ring, &place, &SocketOptions::new())?;
        let connect = || std::os::unix::net::UnixStream::connect_addr(&place);
        let _clients = [connect()?, connect()?, connect()?];
        block_on(&ring, listener.accept())?;
        ring.park_timeout(Duration::from_millis(5))?;
        let other = std::os::unix::net::UnixListener::from(std::os::fd::AsFd::as_fd(&listener).try_clone_to_owned()?);
        other.set_nonblocking(true)?;
        assert_eq!(std::iter::from_fn(|| other.accept().ok()).count(), left);
    }
    Ok(())
}

#[test]
fn a_udp_socket_receives_ahead_only_if_it_is_told_and_only_so_many() -> Test {
    let received = |settings: GkRingBuilder| {
        let ring = build(settings)?;
        let socket = gatotkaca_iouring_streams::net::UdpSocket::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
        let client = std::net::UdpSocket::bind("127.0.0.1:0")?;
        client.connect(socket.local_addr()?)?;
        client.send(b"x")?;
        block_on(&ring, socket.recv_from(vec![0; 4])).0?;
        for _ in 0..12 {
            client.send(b"x")?;
            ring.park_timeout(Duration::from_millis(1))?;
        }
        // Those that were not received are still there for others.
        let other = std::net::UdpSocket::from(std::os::fd::AsFd::as_fd(&socket).try_clone_to_owned()?);
        other.set_nonblocking(true)?;
        Test::Ok(12 - std::iter::from_fn(|| other.recv(&mut [0; 4]).ok()).count())
    };
    let new = GkRingBuilder::new;
    // The one for listeners does not turn it on.
    assert_eq!(received(new().accept_multishot(true))?, 0);
    assert_eq!(received(new().udp_recv_from_multishot(true))?, 12);
    let few = received(new().udp_recv_from_multishot(true).udp_recv_from_ahead(4))?;
    assert!((4..=6).contains(&few), "{few}");
    Ok(())
}

#[test]
fn an_idle_multishot_entry_gives_its_slot_to_an_operation_that_waits_unless_told_otherwise() -> Test {
    for (settings, stops) in [(GkRingBuilder::new(), true), (GkRingBuilder::new().stop_idle_multishot(false), false)] {
        let ring = build(settings.entries(1).completions(1).udp_recv_from_multishot(true))?;
        let socket = gatotkaca_iouring_streams::net::UdpSocket::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
        std::net::UdpSocket::bind("127.0.0.1:0")?.send_to(b"x", socket.local_addr()?)?;
        block_on(&ring, socket.recv_from(vec![0; 4])).0?;
        // The entry goes on, in the only slot.
        let mut nop = ring.start(Nop);
        assert!(poll_once(&mut nop).is_pending());
        let tries = if stops { 1000 } else { 10 };
        let done = (0..tries).any(|_| ring.park_timeout(Duration::from_millis(5)).is_ok() && poll_once(&mut nop).is_ready());
        assert_eq!(done, stops);
        drop(nop);
        // Once nothing waits, the socket goes on as before.
        std::net::UdpSocket::bind("127.0.0.1:0")?.send_to(b"y", socket.local_addr()?)?;
        assert_eq!(block_on(&ring, socket.recv_from(vec![0; 4])).0?.0, 1);
    }
    Ok(())
}

#[test]
fn a_full_peer_is_tried_again_so_often() -> Test {
    use std::os::unix::net::UnixDatagram as Std;
    for (retry, waits) in [(1, false), (300, true)] {
        let ring = build(GkRingBuilder::new().send_retry(Duration::from_millis(retry)))?;
        let path = std::env::temp_dir().join(format!("gk-send-retry-{}-{retry}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let receiver = Std::bind(&path)?;
        // Several senders: one alone would be full with what it sent itself.
        for _ in 0..8 {
            let sender = Std::unbound()?;
            sender.set_nonblocking(true)?;
            while sender.send_to(b"x", &path).is_ok() {}
        }
        let thread = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            receiver.recv(&mut [0]).map(|_| receiver)
        });
        let sender = gatotkaca_iouring_streams::net::UnixDatagram::unbound(&ring)?;
        let mut sent = Ok(0);
        let took = timed(|| sent = block_on(&ring, async { sender.send_to("x", &path).await.0 }));
        std::fs::remove_file(&path)?;
        assert_eq!(sent?, 1);
        assert_eq!(took >= Duration::from_millis(250), waits, "{took:?}");
        drop(join(thread)??);
    }
    Ok(())
}

#[test]
fn a_lock_that_another_has_is_tried_again_so_often() -> Test {
    for (retry, waits) in [(1, false), (300, true)] {
        let ring = build(GkRingBuilder::new().lock_retry(Duration::from_millis(retry)))?;
        let path = std::env::temp_dir().join(format!("gk-lock-retry-{}-{retry}", std::process::id()));
        let other = std::fs::File::create(&path)?;
        other.try_lock()?;
        let thread = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            other.unlock()
        });
        let mut locked = Ok(());
        let took = timed(|| {
            locked = block_on(&ring, async { gatotkaca_iouring_streams::fs::File::open(&ring, &path).await?.lock().await });
        });
        std::fs::remove_file(&path)?;
        locked?;
        assert_eq!(took >= Duration::from_millis(250), waits, "{took:?}");
        join(thread)??;
    }
    Ok(())
}
