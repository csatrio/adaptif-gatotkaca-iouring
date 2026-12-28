//! What the scheduler does when the kernel refuses at one moment: `tests/storm.rs` has it refuse at any.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gk-ring-core/tests/common/mod.rs"]
mod common;
#[path = "../../gk-ring-core/tests/common/faults.rs"]
mod faults;

use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    sync::{Arc, atomic::Ordering::SeqCst},
    task::{Context, Waker},
    time::{Duration, Instant},
};

use common::*;
use gk_ring_core::ring::{Handle, Op};
use gk_ring_scheduler::{Extension, GkRingBuilder, Scheduler};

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

impl gk_ring_core::ring::Completions for Done {
    fn completed(&self, completion: gk_ring_core::ring::Completion) {
        self.0.set(completion.res == 0);
    }
}

#[test]
fn what_the_shutdown_waits_for_goes_on_after_the_kernel_refused_it() -> Test {
    use gk_ring_core::{io_uring::opcode, ring::Ends};
    let done = Rc::new(Cell::new(false));
    let ring = Scheduler::build(&GkRingBuilder::new().entries(4), Hold { done: done.clone(), refusals: 3 })?;
    // SAFETY: it points to nothing, and has one completion.
    unsafe { ring.start_entries([opcode::Nop::new().build()], Ends::Each, Rc::new(Done(done.clone()))) }?;
    drop(ring);
    assert!(done.get() && faults::hits() == 3, "{} refusals", faults::hits());
    Ok(())
}
