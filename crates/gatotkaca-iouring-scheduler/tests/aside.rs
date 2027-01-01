//! Operations that nobody waits for at the moment (`Op::set_aside`).
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    cell::RefCell,
    io::{self, Write as _},
    os::fd::{AsRawFd, OwnedFd},
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{Arc, atomic::Ordering::SeqCst},
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_core::ring::{Handle, Op, Operation, SharedFd, WhileAside};
use gatotkaca_iouring_scheduler::{Extension, GkRingBuilder, Scheduler};
use io_uring::{opcode, squeue::Entry, types::Fd};

const SHORT: Duration = Duration::from_millis(20);
const LONG: Duration = Duration::from_secs(2);

/// A ring with so many slots, all for operations.
fn ring(slots: u32) -> io::Result<Scheduler> {
    Scheduler::build(&GkRingBuilder::new().entries(slots).completions(slots).timer_slot(false), ())
}

type Reading = Op<Read<SharedFd, Vec<u8>>>;

/// A read of an empty pipe, and the end to write to.
fn read(ring: &Handle) -> Test<(Reading, io::PipeWriter)> {
    let (reader, writer) = pipe()?;
    Ok((ring.start(Read(SharedFd::new(OwnedFd::from(reader)), Vec::with_capacity(8))), writer))
}

/// Poll as a task that is only polled when it is woken. `Pending` if that takes longer than `limit`.
fn wait<F: Future + Unpin>(ring: &Scheduler, future: &mut F, limit: Duration) -> Test<Poll<F::Output>> {
    let (flag, start) = (Arc::new(Flag(true.into())), Instant::now());
    let waker = Waker::from(flag.clone());
    while start.elapsed() < limit {
        if flag.0.swap(false, SeqCst)
            && let Poll::Ready(output) = Pin::new(&mut *future).poll(&mut Context::from_waker(&waker))
        {
            return Ok(Poll::Ready(output));
        }
        ring.park_timeout(limit)?;
    }
    Ok(Poll::Pending)
}

#[test]
fn one_that_is_done_keeps_its_result_and_not_its_slot() -> Test {
    // Set aside while it is in flight, and when it was done already.
    for before in [true, false] {
        let ring = ring(1)?;
        let (mut first, mut writer) = read(&ring)?;
        assert!(poll_once(&mut first).is_pending());
        if before {
            first.set_aside(WhileAside::GoesOn);
        }
        ring.submit()?;
        writer.write_all(b"abc")?;
        ring.park_timeout(SHORT)?;
        first.set_aside(WhileAside::GoesOn);
        assert!(matches!(wait(&ring, &mut ring.start(Nop), LONG)?, Poll::Ready(Ok(_))), "its slot is not free, set aside before: {before}");
        let Poll::Ready((result, buf)) = poll_once(&mut first) else { panic!("it has a result") };
        assert_eq!((result?, &buf[..]), (3, &b"abc"[..]));
        assert!(poll_once(&mut first).is_pending(), "nothing is left to return");
    }
    Ok(())
}

#[test]
fn one_that_may_stop_makes_way_and_another_does_not() -> Test {
    for (meanwhile, wanted) in [(WhileAside::MayStop, true), (WhileAside::GoesOn, true), (WhileAside::MayStop, false)] {
        let settings = GkRingBuilder::new().entries(1).completions(1).timer_slot(false).stop_idle_multishot(wanted);
        let ring = Scheduler::build(&settings, ())?;
        let (mut first, mut writer) = read(&ring)?;
        first.set_aside(meanwhile);
        let stops = meanwhile == WhileAside::MayStop && wanted;
        let mut second = ring.start(Nop);
        assert_eq!(wait(&ring, &mut second, if stops { LONG } else { SHORT })?.is_ready(), stops, "{meanwhile:?}, {wanted}");
        writer.write_all(b"abc")?;
        if stops {
            let Poll::Ready((result, buf)) = poll_once(&mut first) else { panic!("it has ended") };
            assert_eq!((errno(result), buf.capacity()), (Some(libc::ECANCELED), 8), "the buffer comes back");
        } else {
            assert!(wait(&ring, &mut second, LONG)?.is_ready());
            assert!(matches!(poll_once(&mut first), Poll::Ready((Ok(3), _))));
        }
    }
    Ok(())
}

#[test]
fn a_task_can_wait_for_it_again() -> Test {
    let ring = ring(1)?;
    let (mut first, mut writer) = read(&ring)?;
    for _ in 0..3 {
        first.set_aside(WhileAside::MayStop);
        first.set_aside(WhileAside::MayStop);
        assert!(wait(&ring, &mut first, SHORT)?.is_pending());
    }
    // It is needed now, and so not stopped for another.
    let flag = Arc::new(Flag::default());
    assert!(Pin::new(&mut first).poll(&mut Context::from_waker(&Waker::from(flag.clone()))).is_pending());
    let mut second = ring.start(Nop);
    assert!(wait(&ring, &mut second, SHORT)?.is_pending() && !flag.0.load(SeqCst));
    writer.write_all(b"abc")?;
    let start = Instant::now();
    while !flag.0.load(SeqCst) {
        assert!(start.elapsed() < LONG, "its task is not woken");
        ring.park_timeout(SHORT)?;
    }
    assert!(matches!(poll_once(&mut first), Poll::Ready((Ok(3), _))));
    assert!(wait(&ring, &mut second, LONG)?.is_ready());
    Ok(())
}

#[test]
fn dropped_it_is_cancelled_and_what_it_has_is_let_go() -> Test {
    on_ring(|ring| {
        for (ended, asked) in [(false, false), (false, true), (true, false)] {
            let (reader, mut writer) = pipe()?;
            let (buf, freed) = Tracked::new(8);
            let mut op = ring.start(Read(SharedFd::new(OwnedFd::from(reader)), buf));
            op.set_aside(WhileAside::GoesOn);
            ring.submit()?;
            if ended {
                writer.write_all(b"abc")?;
                ring.park_timeout(SHORT)?;
            }
            if asked {
                op.cancel();
            }
            drop(op);
            assert_eq!(freed.get(), ended, "not while the kernel uses it");
            let start = Instant::now();
            while !freed.get() {
                assert!(start.elapsed() < LONG);
                ring.park_timeout(SHORT)?;
            }
        }
        Ok(())
    })
}

/// Waits until a pipe has something, and is not to be stopped.
struct Must(SharedFd);

// SAFETY: it points to nothing, and the value holds the pipe.
unsafe impl Operation for Must {
    type Output = io::Result<u32>;
    const CANCEL_ON_DROP: bool = false;

    fn entry(&mut self) -> Entry {
        opcode::PollAdd::new(Fd(self.0.as_raw_fd()), libc::POLLIN as u32).build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<u32> {
        result
    }
}

#[test]
fn what_must_happen_is_not_stopped() -> Test {
    let ring = ring(1)?;
    let (reader, mut writer) = pipe()?;
    let mut must = ring.start(Must(SharedFd::new(OwnedFd::from(reader))));
    must.set_aside(WhileAside::MayStop);
    let mut other = ring.start(Nop);
    assert!(wait(&ring, &mut other, SHORT)?.is_pending());
    writer.write_all(b"x")?;
    assert!(wait(&ring, &mut other, LONG)?.is_ready());
    assert!(matches!(poll_once(&mut must), Poll::Ready(Ok(_))));

    let (reader, mut writer) = pipe()?;
    let Ok(mut close) = SharedFd::new(OwnedFd::from(reader)).close(&ring) else { panic!("the only handle") };
    close.set_aside(WhileAside::MayStop);
    assert!(wait(&ring, &mut ring.start(Nop), LONG)?.is_ready());
    assert!(matches!(poll_once(&mut close), Poll::Ready(Ok(()))));
    assert_eq!(kind(writer.write_all(b"x")), Some(io::ErrorKind::BrokenPipe));
    Ok(())
}

#[test]
fn it_can_be_cancelled_while_it_is_aside() -> Test {
    on_ring(|ring| {
        let (mut op, _writer) = read(ring)?;
        op.set_aside(WhileAside::GoesOn);
        op.cancel();
        assert!(matches!(wait(ring, &mut op, LONG)?, Poll::Ready((Err(error), _)) if error.raw_os_error() == Some(libc::ECANCELED)));
        Ok(())
    })
}

/// Polls an operation right after the scheduler looked at who waits.
#[derive(Default)]
struct Asks(RefCell<Vec<Reading>>);

impl Extension for Asks {
    fn before_enter(&self, _ring: &Handle) {
        self.0.borrow_mut().retain_mut(|op| poll_once(op).is_pending());
    }
}

/// It counts as one whose slot will be free, until its task has it again.
#[test]
fn one_that_was_stopped_and_taken_back_counts_no_longer_as_stopping() -> Test {
    let settings = GkRingBuilder::new().entries(1).completions(1).timer_slot(false);
    let ring = Scheduler::build(&settings, Asks::default())?;
    let mut writers = Vec::new();
    for _ in 0..3 {
        let (mut op, writer) = read(&ring)?;
        writers.push(writer);
        op.set_aside(WhileAside::MayStop);
        ring.submit()?;
        ring.extension().0.borrow_mut().push(op);
        let (flag, mut other) = (Arc::new(Flag(true.into())), ring.start(Nop));
        let start = Instant::now();
        while !(flag.0.swap(false, SeqCst) && Pin::new(&mut other).poll(&mut Context::from_waker(&Waker::from(flag.clone()))).is_ready()) {
            assert!(start.elapsed() < LONG, "nobody is stopped any more");
            ring.park_timeout(SHORT)?;
        }
    }
    Ok(())
}

struct Panics;

impl Wake for Panics {
    fn wake(self: Arc<Self>) {
        std::panic::resume_unwind(Box::new(()));
    }
}

/// After a panic a completion can be taken off the ring and not be told of yet. Who asks then is woken for it.
#[test]
fn who_asks_while_the_completion_is_on_its_way_is_woken() -> Test {
    on_ring(|ring| {
        let (mut first, mut second) = (ring.start(Nop), ring.start(Nop));
        assert!(Pin::new(&mut first).poll(&mut Context::from_waker(&Waker::from(Arc::new(Panics)))).is_pending());
        second.set_aside(WhileAside::MayStop);
        assert!(catch_unwind(AssertUnwindSafe(|| ring.park_timeout(SHORT))).is_err());
        assert!(matches!(wait(ring, &mut second, LONG)?, Poll::Ready(Ok(_))));
        assert!(poll_once(&mut first).is_ready());
        Ok(())
    })
}

#[test]
fn a_ring_that_is_closed_leaves_it_pending_and_its_memory_alone() -> Test {
    let settings = GkRingBuilder::new().shutdown_wait(Duration::ZERO);
    for asked_before in [true, false] {
        let ring = Scheduler::build(&settings, ())?;
        let (reader, _writer) = pipe()?;
        let (buf, freed) = Tracked::new(8);
        let mut op = ring.start(Read(SharedFd::new(OwnedFd::from(reader)), buf));
        if asked_before {
            op.set_aside(WhileAside::MayStop);
        }
        // Closed without a wait, and nothing drives it any more.
        ring.submit()?;
        let handle = (*ring).clone();
        drop(ring);
        assert!(handle.is_closed());
        op.set_aside(WhileAside::MayStop);
        let ended = poll_once(&mut op).is_ready();
        drop(op);
        assert_eq!(freed.get(), ended, "freed only if the kernel said that it is done");
    }
    Ok(())
}
