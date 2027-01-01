//! What the scheduler does when the kernel refuses at one moment: `tests/storm.rs` has it refuse at any.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;
#[path = "../../gatotkaca-iouring-core/tests/common/faults.rs"]
mod faults;

use std::{
    cell::{Cell, RefCell},
    pin::Pin,
    rc::Rc,
    sync::{Arc, atomic::Ordering::SeqCst},
    task::{Context, Waker},
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::completion::Ends;
use gatotkaca_iouring_core::ring::{Handle, Op};
use gatotkaca_iouring_scheduler::timers::{Sleep, sleep};
use gatotkaca_iouring_scheduler::{Extension, GkRingBuilder, Round, Scheduler};
use io_uring::opcode;

/// Starts one operation each time before the kernel is entered, when it is told to.
#[derive(Default)]
struct Starter {
    armed: Cell<bool>,
    started: RefCell<Vec<Op<Hour>>>,
}

impl Extension for Starter {
    fn before_enter(&self, ring: &Handle) {
        if self.armed.take() {
            // The next submit finds no room for completions, so that what is there is reaped.
            faults::refuse(1, libc::EBUSY);
            self.started.borrow_mut().push(ring.start(Hour::new()));
        }
    }
}

#[test]
fn park_does_not_sleep_over_what_a_hook_had_reaped() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(2).completions(16), Starter::default())?;
    let flag = Arc::new(Flag::default());
    let mut nop = ring.start(Nop);
    assert!(std::pin::Pin::new(&mut nop).poll(&mut Context::from_waker(&Waker::from(flag.clone()))).is_pending());
    // The kernel is done with it, and nobody took the completion yet.
    ring.with_submitter(|submitter| submitter.submit_and_wait(1))??;
    // The queue is full: the operation of the hook needs room.
    let _full = [ring.start(Hour::new()), ring.start(Hour::new())];
    ring.extension().armed.set(true);
    let start = Instant::now();
    ring.park_timeout(Duration::from_secs(5))?;
    assert!(start.elapsed() < Duration::from_secs(2), "it slept for {:?}", start.elapsed());
    assert!(flag.0.load(SeqCst), "the task was woken");
    assert_eq!(faults::hits(), 1);
    Ok(())
}

/// Holds the shutdown until `done`.
struct Hold {
    done: Rc<Cell<bool>>,
    refusals: u32,
}

impl Extension for Hold {
    fn shutdown(&self, _ring: &Handle) {
        faults::refuse(self.refusals, libc::EAGAIN);
    }

    fn hold_shutdown(&self, _ring: &Handle, waited: Duration) -> bool {
        !self.done.get() && waited < Duration::from_secs(5)
    }
}

/// Notes that it completed, unless it was cancelled.
struct Done(Rc<Cell<bool>>);

impl gatotkaca_iouring_contracts::completion::Completions for Done {
    fn completed(&self, completion: gatotkaca_iouring_contracts::completion::Completion) {
        self.0.set(completion.res == 0);
    }
}

#[test]
fn what_the_shutdown_waits_for_goes_on_after_the_kernel_refused_it() -> Test {
    let done = Rc::new(Cell::new(false));
    let ring = Scheduler::build(&GkRingBuilder::new().entries(4), Hold { done: done.clone(), refusals: 3 })?;
    // SAFETY: it points to nothing, and has one completion.
    unsafe { ring.start_entries([opcode::Nop::new().build()], Ends::Each, Rc::new(Done(done.clone()))) }?;
    drop(ring);
    assert!(done.get() && faults::hits() == 3, "{} refusals", faults::hits());
    Ok(())
}

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

/// Drive `ring`, whatever it answers, until `sleep` is over. Returns when that was, from `start` on.
fn until_over<X: Extension>(ring: &Scheduler<X>, sleep: &mut Pin<Box<Sleep<Handle>>>, start: Instant, park: bool) -> Duration {
    while poll_once(sleep).is_pending() && start.elapsed() < ms(2000) {
        let _ = if park { ring.park_timeout(ms(500)) } else { ring.submit() };
    }
    start.elapsed()
}

/// Counts the completions.
#[derive(Default)]
struct Count(Cell<usize>);

impl Extension for Count {
    fn after_reap(&self, _ring: &Handle, round: Round) {
        self.0.set(self.0.get() + round.completions);
    }
}

#[test]
fn a_timer_is_on_time_though_the_kernel_was_told_late() -> Test {
    // Refused once, for want of memory; and left in the queue, behind an entry with which the kernel stops.
    for submit_all in [true, false] {
        let ring = Scheduler::build(&GkRingBuilder::new().entries(8).submit_all(submit_all), Count::default())?;
        let (start, mut timer) = (Instant::now(), Box::pin(sleep(&*ring, ms(100))));
        assert!(poll_once(&mut timer).is_pending());
        if submit_all {
            faults::refuse(1, libc::EAGAIN);
            assert_eq!(errno(ring.park()), Some(libc::EAGAIN));
        } else {
            let refused = opcode::Timeout::new(std::ptr::null()).build();
            // SAFETY: a null pointer is no memory, and is answered with an error.
            unsafe { ring.start_entries([refused], Ends::Each, Log::new(())) }?;
            ring.park()?;
        }
        assert_eq!(ring.backlog().entries, 1, "the kernel does not know of the timer");
        // The task is busy.
        std::thread::sleep(ms(80));
        let over = until_over(&ring, &mut timer, start, true);
        assert!((ms(100)..ms(160)).contains(&over), "{over:?}, submit_all {submit_all}");
        // From here on the kernel is told again, and the end of a sleep is a completion.
        ring.extension().0.set(0);
        block_on(&ring, sleep(&*ring, ms(20)))?;
        assert!(ring.extension().0.get() > 0);
    }
    Ok(())
}

#[test]
fn a_timer_is_on_time_while_the_kernel_takes_nothing() -> Test {
    // Before the kernel was told of it, and after.
    for (told, park) in [(false, true), (true, true), (false, false), (true, false)] {
        let ring = Scheduler::new(8)?;
        let (start, mut sleep) = (Instant::now(), Box::pin(sleep(&*ring, ms(30))));
        assert!(poll_once(&mut sleep).is_pending());
        if told {
            ring.park_timeout(ms(1))?;
            assert_eq!(ring.backlog().entries, 0);
        }
        // Something to submit, so that it refuses.
        let _nop = ring.start(Nop);
        faults::refuse(u32::MAX, libc::EAGAIN);
        let over = until_over(&ring, &mut sleep, start, park);
        faults::refuse(0, 0);
        assert!((ms(30)..ms(500)).contains(&over), "{over:?}, told {told}, park {park}");
        assert!(ring.backlog().entries <= 2, "it is not queued again and again");
    }
    Ok(())
}

#[test]
fn a_timer_is_on_time_when_the_kernel_stops_at_what_it_refuses() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(8).submit_all(false), ())?;
    let mut sleep = Box::pin(sleep(&*ring, ms(20)));
    assert!(poll_once(&mut sleep).is_pending());
    ring.park_timeout(ms(1))?;
    for _ in 0..3 {
        let refused = opcode::Timeout::new(std::ptr::null()).build();
        // SAFETY: a null pointer is no memory, and is answered with an error.
        unsafe { ring.start_entries([refused], Ends::Each, Log::new(())) }?;
    }
    std::thread::sleep(ms(25));
    // Each call gets one further, and none hands out what the kernel has to tell.
    ring.submit()?;
    assert_eq!(ring.backlog().entries, 2);
    assert!(poll_once(&mut sleep).is_ready());
    Ok(())
}
