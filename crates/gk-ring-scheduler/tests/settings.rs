//! Each setting of `GkRingBuilder` changes what it says (docs/QA.md Q21).
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gk-ring-core/tests/common/mod.rs"]
mod common;

use std::{
    io::ErrorKind,
    net::{TcpListener, TcpStream},
    os::fd::AsRawFd,
    task::Poll,
    time::{Duration, Instant},
};

use common::*;
use gk_ring_contracts::{completion::Ends, work::Wait};
use gk_ring_core::{
    fs,
    io_uring::{
        opcode,
        squeue::Entry,
        types::{Fd, Timespec},
    },
    net,
    ring::{Operation, SharedFd},
};
use gk_ring_scheduler::{Extension, GkRingBuilder, Scheduler, TaskRun};

fn build(settings: GkRingBuilder) -> Scheduler {
    Scheduler::build(&settings, ()).unwrap()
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
    type Output = std::io::Result<u32>;
    const CANCEL_ON_DROP: bool = false;

    fn entry(&mut self) -> Entry {
        opcode::Timeout::new(&*self.0).build()
    }

    fn complete(self, result: std::io::Result<u32>, _flags: u32) -> Self::Output {
        result
    }
}

fn stubborn(millis: u32) -> Stubborn {
    Stubborn(Box::new(Timespec::new().nsec(millis * 1_000_000)))
}

#[test]
fn every_task_run_drives_operations_and_messages() {
    for task_run in [TaskRun::Deferred, TaskRun::Cooperative, TaskRun::Immediate] {
        let ring = build(GkRingBuilder::new().entries(4).completions(8).task_run(task_run));
        let ops: Vec<_> = (0..100).map(|_| ring.start(Nop)).collect();
        block_on(&ring, async {
            for op in ops {
                assert_eq!(op.await.unwrap(), 0, "{task_run:?}");
            }
        });
        let start = Instant::now();
        assert!(block_on(&ring, ring.start(stubborn(20))).is_err_and(|error| error.raw_os_error() == Some(libc::ETIME)));
        assert!(start.elapsed() >= Duration::from_millis(20));
        let (there, owner) = (Scheduler::new(4).unwrap(), Log::new(()));
        let inbox = ring.open_inbox(owner.clone()).unwrap();
        block_on(&there, there.start(Message { ring: ring.as_raw_fd(), user_data: inbox.user_data() })).unwrap();
        owner.wait(&ring, 1);
    }
}

#[test]
fn the_queue_sizes_are_those_asked_for() {
    let sizes = |settings: GkRingBuilder| {
        let ring = build(settings);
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
        (fits(8), fits(9))
    };
    assert_eq!(sizes(GkRingBuilder::new().entries(8)), (true, false));
    assert_eq!(sizes(GkRingBuilder::new().entries(16)), (true, true));
    // The kernel refuses a completion queue smaller than the submission queue.
    assert!(Scheduler::build(&GkRingBuilder::new().entries(16).completions(4), ()).is_err());
}

#[test]
fn a_full_queue_is_submitted_only_as_often_as_allowed() {
    let ring = build(GkRingBuilder::new().entries(1).full_queue_submits(0));
    let _first = ring.start(Nop);
    let Poll::Ready(refused) = poll_once(&mut ring.start(Nop)) else { panic!("not refused") };
    assert_eq!(errno(refused), Some(libc::EBUSY));
    ring.submit().unwrap();
    assert!(poll_once(&mut ring.start(Nop)).is_pending(), "there is room again");

    let ring = build(GkRingBuilder::new().entries(1).full_queue_submits(1));
    let _first = ring.start(Nop);
    assert!(poll_once(&mut ring.start(Nop)).is_pending());
}

#[test]
fn no_more_is_open_than_allowed() {
    let ring = build(GkRingBuilder::new().max_in_flight(2));
    let (_a, b) = (ring.start(Nop), ring.start(Nop));
    let Poll::Ready(refused) = poll_once(&mut ring.start(Nop)) else { panic!("not refused") };
    assert_eq!(refused.unwrap_err().kind(), ErrorKind::OutOfMemory);
    assert!(ring.open_inbox(Log::new(())).is_err());
    block_on(&ring, b).unwrap();
    assert!(ring.open_inbox(Log::new(())).is_ok());
    for wrong in [0, u32::MAX] {
        let error = Scheduler::build(&GkRingBuilder::new().max_in_flight(wrong), ()).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
    }
}

/// An entry the kernel refuses while it is submitted.
fn refused() -> Entry {
    opcode::Read::new(Fd(-1), std::ptr::null_mut(), 0).build().personality(u16::MAX)
}

#[test]
fn submit_all_decides_what_happens_behind_a_refused_entry() {
    for submit_all in [true, false] {
        let ring = build(GkRingBuilder::new().submit_all(submit_all));
        let owner = Log::new(());
        // SAFETY: the entry is refused before its pointer is looked at, and has one completion.
        unsafe { ring.start_entries([refused()], Ends::Each, owner.clone()) }.unwrap();
        let mut behind = ring.start(Nop);
        assert!(poll_once(&mut behind).is_pending());
        ring.submit().unwrap();
        assert_eq!(owner.seen(), [(0, -libc::EINVAL, true)]);
        assert_eq!(poll_once(&mut behind).is_ready(), submit_all);
        ring.submit().unwrap();
        assert!(submit_all || poll_once(&mut behind).is_ready(), "it goes with the next submit");
    }
}

#[test]
fn files_and_connections_are_closed_on_exec_unless_told_otherwise() {
    // SAFETY: a plain call on an open file.
    let closed_on_exec = |fd: SharedFd| unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFD) } == libc::FD_CLOEXEC;
    // The descriptor of a file and of a connection, opened with flags of the caller.
    let opened = |settings: GkRingBuilder, open_flags: i32, accept_flags: i32| {
        let ring = build(settings);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        block_on(&ring, async {
            let options = fs::OpenOptions::new().read(true).custom_flags(open_flags);
            let file = fs::open(&ring, "/dev/null", &options).await.unwrap();
            let connection = net::accept(&ring, &SharedFd::new(listener), accept_flags).await.unwrap().0;
            (closed_on_exec(file), closed_on_exec(connection))
        })
    };
    let new = GkRingBuilder::new;
    assert_eq!(opened(new(), 0, 0), (true, true));
    assert_eq!(opened(new().open_close_on_exec(false), 0, 0), (false, true));
    assert_eq!(opened(new().accept_close_on_exec(false), 0, 0), (true, false));
    // Off means that the caller decides.
    let off = new().open_close_on_exec(false).accept_close_on_exec(false);
    assert_eq!(opened(off, libc::O_CLOEXEC, libc::SOCK_CLOEXEC), (true, true));
}

#[test]
fn the_defaults_are_the_safe_choice_and_sending_works_without_it() {
    let settings = GkRingBuilder::new();
    assert!(settings.open_close_on_exec && settings.accept_close_on_exec && settings.send_no_signal);
    let ring = build(settings.send_no_signal(false));
    let (client, server) = tcp_pair();
    let server = SharedFd::new(server);
    assert_eq!(block_on(&ring, net::send(&ring, &server, "ping", 0)).0.unwrap(), 4);
    drop(client);
    // The peer's answer that it is gone can take a moment.
    for _ in 0..100 {
        let (result, _) = block_on(&ring, net::send(&ring, &server, "x", 0));
        if errno(result) == Some(libc::EPIPE) {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("no EPIPE");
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
fn the_wait_is_the_configured_one_and_an_extension_may_change_it() {
    fn park<X: Extension>(extension: X, ready: usize) -> Duration {
        let settings = GkRingBuilder::new().wait(Wait { completions: 2, at_most: Duration::ZERO });
        let ring = Scheduler::build(&settings, extension).unwrap();
        let _nops: Vec<_> = (0..ready).map(|_| ring.start(Nop)).collect();
        timed(|| ring.park_timeout(Duration::from_millis(100)).unwrap())
    }
    let (at_once, slept) = (|time| time < Duration::from_millis(90), |time| time >= Duration::from_millis(100));
    assert!(slept(park((), 1)) && at_once(park((), 2)));
    assert!(slept(park((Plain, Plain), 1)) && at_once(park((Plain, Plain), 2)));
    // Of two, both are asked.
    for time in [park((Doubles, Plain), 3), park((Plain, Doubles), 3), park((Doubles, Doubles), 7)] {
        assert!(slept(time));
    }
    assert!(at_once(park((Doubles, Doubles), 8)));
}

#[test]
fn the_shutdown_waits_as_long_as_it_is_told() {
    // Without time, what is in flight is left to the kernel, and its future never ends.
    let ring = build(GkRingBuilder::new().shutdown_wait(Duration::ZERO));
    let mut op = ring.start(stubborn(300));
    ring.submit().unwrap();
    assert!(timed(|| drop(ring)) < Duration::from_millis(200));
    assert!(poll_once(&mut op).is_pending());

    // With all the time there is, and with a sleep that is longer than the operation.
    for settings in [
        GkRingBuilder::new().shutdown_wait(Duration::MAX),
        GkRingBuilder::new().shutdown_poll(Duration::MAX).shutdown_error_pause(Duration::ZERO),
    ] {
        let ring = build(settings);
        let mut op = ring.start(stubborn(50));
        ring.submit().unwrap();
        drop(ring);
        assert!(poll_once(&mut op).is_ready());
    }
}

#[test]
fn one_builder_serves_many_rings() {
    let settings = GkRingBuilder::new().entries(8);
    let rings: Vec<_> = (0..3).map(|_| Scheduler::build(&settings, ()).unwrap()).collect();
    assert!(rings.iter().all(|ring| block_on(ring, ring.start(Nop)).is_ok()));
}
