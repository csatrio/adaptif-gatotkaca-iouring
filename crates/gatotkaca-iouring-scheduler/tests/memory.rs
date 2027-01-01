//! Memory over time: what is started and cancelled again and again leaves nothing behind, at whatever moment it is given up
//! (`common/held.rs` of the core says how that is seen).
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;
#[path = "../../gatotkaca-iouring-core/tests/common/held.rs"]
mod held;

use std::{
    cell::Cell,
    io::{self, Write as _},
    os::fd::OwnedFd,
    rc::Rc,
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::completion::Ends;
use gatotkaca_iouring_core::{
    advanced::chain,
    ring::{Handle, Op, SharedFd, Token, WhileAside},
};
use gatotkaca_iouring_scheduler::timers::{sleep, timeout};
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler, SqPoll, TaskRun};
use held::{ROUNDS, growth, growth_over};
use io_uring::{
    opcode,
    squeue::Entry,
    types::{TimeoutFlags, Timespec},
};

const LONG: Duration = Duration::from_secs(2);

/// A read of a pipe into which nobody writes, whether its buffer was freed, and the other end.
type IdleRead = (Op<Read<SharedFd, Tracked>>, Rc<Cell<bool>>, io::PipeWriter);

fn idle_read(ring: &Handle) -> Test<IdleRead> {
    let (reader, writer) = pipe()?;
    let (buf, freed) = Tracked::new(8);
    Ok((ring.start(Read(SharedFd::new(OwnedFd::from(reader)), buf)), freed, writer))
}

/// Drive `ring` until `ended` says so.
#[track_caller]
fn until(ring: &Scheduler, what: &str, ended: impl Fn() -> bool) -> io::Result<()> {
    let start = Instant::now();
    while !ended() {
        assert!(start.elapsed() < LONG, "{what}");
        ring.park_timeout(Duration::from_millis(5))?;
    }
    Ok(())
}

fn nop() -> Entry {
    opcode::Nop::new().build()
}

/// An entry that ends only if it is cancelled.
fn hour() -> Entry {
    static HOUR: Timespec = Timespec::new().sec(3600);
    opcode::Timeout::new(&raw const HOUR).build()
}

/// An entry that goes off every other millisecond until it is cancelled.
fn often() -> Entry {
    static SOON: Timespec = Timespec::new().nsec(2_000_000);
    opcode::Timeout::new(&raw const SOON).flags(TimeoutFlags::MULTISHOT).build()
}

fn start<const N: usize>(ring: &Handle, entries: [Entry; N], owner: &Rc<Log>) -> io::Result<Token> {
    // SAFETY: the times are static, and nothing else is pointed to.
    unsafe { ring.start_entries(entries, Ends::Each, owner.clone()) }
}

fn ended(log: &Log) -> bool {
    log.seen().iter().any(|(_, _, last)| *last)
}

/// A ring with `slots` slots, all of them for operations.
fn ring(slots: u32) -> io::Result<Scheduler> {
    Scheduler::build(&GkRingBuilder::new().entries(slots).completions(slots).timer_slot(false), ())
}

/// The measure itself: it finds what is kept for good, and passes over what is only held for a while.
#[test]
fn the_count_finds_a_leak_and_not_what_is_held_for_a_while() -> Test {
    let mut kept = Vec::new();
    assert!(
        growth_over(20, |round| {
            kept.push(round);
            Ok(())
        })? > 0,
        "a list with one number for each time"
    );
    // A slow one too: a byte each time, in a list that doubles.
    let mut bytes = Vec::new();
    assert!(
        growth_over(20, |_| {
            bytes.push(0u8);
            Ok(())
        })? > 0,
        "a list with one byte for each time"
    );
    // There at some counts and gone at others, as a cancel that is asked again later is.
    let mut held = Vec::new();
    let grown = growth_over(20, |round| {
        if round % 7 < 3 {
            held.push(Box::new(round))
        } else {
            held.clear()
        }
        Ok(())
    })?;
    assert_eq!(grown, 0, "what is let go again");
    Ok(())
}

#[test]
fn an_operation_dropped_at_any_moment_leaves_nothing() -> Test {
    on_ring(|ring| {
        let grown = growth(|round| {
            let (mut read, freed, mut writer) = idle_read(ring)?;
            let moment = round % 5;
            if moment >= 1 {
                assert!(poll_once(&mut read).is_pending());
            }
            if moment >= 2 {
                ring.submit()?;
            }
            if moment == 3 {
                // Done, and not polled.
                writer.write_all(b"x")?;
                ring.submit()?;
            }
            if moment == 4 {
                read.cancel();
            }
            drop(read);
            until(ring, "a dropped read keeps its buffer", || freed.get())?;
            Ok(())
        })?;
        assert_eq!(grown, 0, "bytes more after three times as many");
        Ok(())
    })
}

#[test]
fn an_operation_that_is_cancelled_and_awaited_leaves_nothing() -> Test {
    on_ring(|ring| {
        let grown = growth(|round| {
            let (mut read, freed, _writer) = idle_read(ring)?;
            if round % 2 == 0 {
                ring.submit()?;
            }
            read.cancel();
            let (result, buf) = block_on(ring, read);
            assert_eq!(errno(result), Some(libc::ECANCELED));
            drop(buf);
            assert!(freed.get());
            Ok(())
        })?;
        assert_eq!(grown, 0, "bytes more after three times as many");
        Ok(())
    })
}

/// Between two entries of a chain a cancel finds nothing, and the scheduler asks again. The first entry, which is over, is then not found for the
/// second time: with a time to wait it is kept for that long, so many of them at once as there are chains in that time. Without one that is none.
#[test]
fn a_chain_cancelled_between_its_entries_leaves_nothing() -> Test {
    for retry in [Duration::ZERO, Duration::MAX] {
        let ring = Scheduler::build(&GkRingBuilder::new().cancel_retry(retry), ())?;
        let grown = growth(|_| {
            let log = Log::new(());
            let token = start(&ring, chain([nop(), hour()]), &log)?;
            ring.cancel(token)?;
            until(&ring, "a cancelled chain goes on", || ended(&log))?;
            Ok(())
        })?;
        assert_eq!(grown, 0, "bytes more after three times as many, with a retry of {retry:?}");
    }
    Ok(())
}

/// A multishot timeout that is going off is not found, also not the second time. With a retry of `Duration::MAX` it is then not asked for again,
/// and ends here because its owner is asked to cancel it once more.
#[test]
fn a_multishot_timeout_that_is_missed_again_and_again_leaves_nothing() -> Test {
    for retry in [Duration::from_millis(1), Duration::MAX] {
        let ring = Scheduler::build(&GkRingBuilder::new().entries(8).cancel_retry(retry), ())?;
        let mut missed_twice = 0;
        let grown = growth_over(ROUNDS / 3, |_| {
            let log = Log::new(());
            let token = start(&ring, [often()], &log)?;
            log.wait(&ring, 1)?;
            // It goes off, and nobody drives the ring: the first cancel misses. So does the second, which comes at once.
            std::thread::sleep(Duration::from_millis(3));
            ring.cancel(token)?;
            ring.submit()?;
            std::thread::sleep(Duration::from_millis(3));
            ring.submit()?;
            let start = Instant::now();
            while !ended(&log) {
                assert!(start.elapsed() < LONG, "a cancelled timeout goes on");
                if start.elapsed() > Duration::from_millis(8) {
                    missed_twice += 1;
                    ring.cancel(token)?;
                }
                ring.park_timeout(Duration::from_millis(5))?;
            }
            Ok(())
        })?;
        assert_eq!(grown, 0, "bytes more after three times as many, with a retry of {retry:?} ({missed_twice} were asked by hand)");
    }
    Ok(())
}

/// More operations than slots: those that wait in line are dropped there, or after they were woken.
#[test]
fn operations_dropped_while_they_wait_for_a_slot_leave_nothing() -> Test {
    let ring = ring(4)?;
    let grown = growth(|round| {
        let mut reads = Vec::new();
        for _ in 0..8 {
            let (mut read, freed, writer) = idle_read(&ring)?;
            assert!(poll_once(&mut read).is_pending());
            reads.push((read, freed, writer));
        }
        ring.submit()?;
        let mut freed = Vec::new();
        // Those that have a slot first, so that the others are woken, or those in line first.
        if round % 2 == 0 {
            reads.reverse();
        }
        for (index, (read, was_freed, writer)) in reads.into_iter().enumerate() {
            drop(read);
            if round % 3 == 0 && index % 2 == 0 {
                ring.park_timeout(Duration::ZERO)?;
            }
            freed.push((was_freed, writer));
        }
        until(&ring, "a dropped read keeps its buffer", || freed.iter().all(|(freed, _)| freed.get()))?;
        Ok(())
    })?;
    assert_eq!(grown, 0, "bytes more after three times as many");
    Ok(())
}

/// Operations that nobody waits for: dropped, taken back, stopped for another that waits for a slot, and done meanwhile.
#[test]
fn operations_that_are_set_aside_leave_nothing() -> Test {
    let ring = ring(2)?;
    let grown = growth(|round| {
        let mut freed = Vec::new();
        let mut kept = Vec::new();
        for which in 0..2 {
            let (mut read, was_freed, mut writer) = idle_read(&ring)?;
            if round % 2 == 0 {
                ring.submit()?;
            }
            read.set_aside(if (round + which) % 2 == 0 { WhileAside::MayStop } else { WhileAside::GoesOn });
            match (round / 2 + which) % 4 {
                0 => {}
                1 => {
                    assert!(poll_once(&mut read).is_pending());
                    read.set_aside(WhileAside::MayStop);
                }
                2 => {
                    writer.write_all(b"x")?;
                    ring.submit()?;
                }
                _ => read.cancel(),
            }
            freed.push((was_freed, writer));
            kept.push(read);
        }
        // Another one wants a slot: one that may stop is asked to.
        let mut other = ring.start(Nop);
        if poll_once(&mut other).is_pending() {
            ring.park_timeout(Duration::from_millis(1))?;
        }
        if round % 3 == 0 {
            kept.reverse();
        }
        drop(kept);
        drop(other);
        until(&ring, "a dropped read keeps its buffer", || freed.iter().all(|(freed, _)| freed.get()))?;
        Ok(())
    })?;
    assert_eq!(grown, 0, "bytes more after three times as many");
    Ok(())
}

/// The cancel of what is dropped finds no room in the queue.
#[test]
fn an_operation_dropped_while_the_queue_is_full_leaves_nothing() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(4).full_queue_submits(0), ())?;
    let grown = growth(|_| {
        let (read, freed, _writer) = idle_read(&ring)?;
        ring.submit()?;
        let nops: Vec<_> = (0..4).map(|_| ring.start(Nop)).collect();
        drop(read);
        until(&ring, "a dropped read keeps its buffer", || freed.get())?;
        drop(nops);
        Ok(())
    })?;
    assert_eq!(grown, 0, "bytes more after three times as many");
    Ok(())
}

/// Rings that come and go with something in flight, which the shutdown cancels.
#[test]
fn a_ring_that_goes_with_work_in_flight_leaves_nothing() -> Test {
    let grown = growth(|round| {
        let ring = ring(4)?;
        let log = Log::new(());
        start(&ring, chain([nop(), hour()]), &log)?;
        start(&ring, [often()], &log)?;
        let mut reads = Vec::new();
        for which in 0..4 {
            let (mut read, freed, writer) = idle_read(&ring)?;
            if which % 2 == 0 {
                assert!(poll_once(&mut read).is_pending());
            }
            if which == 1 {
                read.set_aside(WhileAside::MayStop);
            }
            reads.push((read, freed, writer));
        }
        if round % 2 == 0 {
            ring.park_timeout(Duration::from_millis(1))?;
        }
        if round % 4 < 2 {
            drop(ring);
            drop(reads);
        } else {
            let freed: Vec<_> = reads.into_iter().map(|(_, freed, writer)| (freed, writer)).collect();
            drop(ring);
            assert!(freed.iter().all(|(freed, _)| freed.get()), "the shutdown waits for what it cancelled");
        }
        assert_eq!(Rc::strong_count(&log), 1, "the owner is let go, not leaked");
        Ok(())
    })?;
    assert_eq!(grown, 0, "bytes more after three times as many");
    Ok(())
}

/// Timers that are taken back before they are due, moved, or never asked again, and a time limit that gives up a read. With the timer of the
/// kernel and without.
#[test]
fn timers_and_time_limits_that_are_given_up_leave_nothing() -> Test {
    for timer_slot in [true, false] {
        let ring = Scheduler::build(&GkRingBuilder::new().entries(8).timer_slot(timer_slot), ())?;
        let handle: &Handle = &ring;
        let grown = growth(|round| {
            let mut sleeps: Vec<_> =
                (0..8).map(|which| Box::pin(sleep(handle, Duration::from_millis(1 + (which + round as u64) % 3 * 500)))).collect();
            for (which, sleep) in sleeps.iter_mut().enumerate() {
                if which % 4 != 0 {
                    assert!(poll_once(sleep).is_pending());
                }
                if which % 3 == 0 {
                    sleep.as_mut().reset(Instant::now() + Duration::from_millis(which as u64 * 700));
                }
            }
            if round % 2 == 0 {
                ring.park_timeout(Duration::from_millis(1))?;
            }
            if round % 3 == 0 {
                sleeps.reverse();
            }
            drop(sleeps);
            if round % 8 == 0 {
                let (read, freed, _writer) = idle_read(&ring)?;
                let limited = block_on(&ring, timeout(handle, Duration::from_millis(1), read));
                assert_eq!(kind(limited), Some(io::ErrorKind::TimedOut));
                until(&ring, "a read that was given up keeps its buffer", || freed.get())?;
            }
            Ok(())
        })?;
        assert_eq!(grown, 0, "bytes more after three times as many, with the timer of the kernel: {timer_slot}");
    }
    Ok(())
}

/// The same on the rings that take completions at other moments: there a cancel meets what is just being done.
#[test]
fn what_is_given_up_leaves_nothing_on_any_kind_of_ring() -> Test {
    let kinds = [
        GkRingBuilder::new().task_run(TaskRun::Cooperative),
        GkRingBuilder::new().task_run(TaskRun::Immediate),
        GkRingBuilder::new().sq_poll(SqPoll::On { idle: Duration::from_millis(1) }),
    ];
    for (kind, settings) in kinds.into_iter().enumerate() {
        let ring = Scheduler::build(&settings.entries(8), ())?;
        let grown = growth_over(ROUNDS / 3, |round| {
            let (mut read, freed, mut writer) = idle_read(&ring)?;
            let log = Log::new(());
            let token = match round % 3 {
                0 => start(&ring, chain([nop(), hour()]), &log)?,
                1 => start(&ring, [often()], &log)?,
                _ => start(&ring, [often(), hour()], &log)?,
            };
            if round % 2 == 0 {
                assert!(poll_once(&mut read).is_pending());
            }
            if round % 4 < 2 {
                ring.park_timeout(Duration::from_millis(3))?;
            }
            match round % 5 {
                0 => read.set_aside(WhileAside::MayStop),
                1 => read.cancel(),
                // Done as it is dropped.
                2 => writer.write_all(b"x")?,
                _ => {}
            }
            drop(read);
            ring.cancel(token)?;
            until(&ring, "something that was cancelled goes on", || freed.get() && ended(&log))?;
            Ok(())
        })?;
        assert_eq!(grown, 0, "bytes more after three times as many, on ring {kind}");
    }
    Ok(())
}
