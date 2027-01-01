//! Operations that find every slot of the ring in use wait in line for one (docs/QA.md Q30).
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    cell::{Cell, RefCell},
    io::{self, ErrorKind, PipeReader},
    os::fd::{AsRawFd, OwnedFd},
    pin::{Pin, pin},
    rc::Rc,
    sync::{Arc, atomic::Ordering::SeqCst},
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::{
    completion::{Completion, Completions, Ends},
    target::Target,
    work::{Idle, Place},
};
use gatotkaca_iouring_core::{
    advanced::poll_multi,
    fs,
    ring::{Handle, Op, SharedFd, Token},
};
use gatotkaca_iouring_scheduler::{Extension, GkRingBuilder, Scheduler};
use io_uring::{opcode, types::Fd};

/// A ring with `slots` slots, all of them for operations.
fn ring(slots: u32) -> io::Result<Scheduler> {
    Scheduler::build(&GkRingBuilder::new().entries(slots).completions(slots).timer_slot(false), ())
}

/// A task that is polled by hand.
struct Task(Arc<Flag>, Waker);

impl Task {
    fn new() -> Self {
        let flag = Arc::new(Flag::default());
        Self(flag.clone(), Waker::from(flag))
    }

    fn poll<F: Future + Unpin>(&self, future: &mut F) -> Poll<F::Output> {
        Pin::new(future).poll(&mut Context::from_waker(&self.1))
    }

    /// Whether it was woken since the last time this was asked.
    fn woken(&self) -> bool {
        self.0.0.swap(false, SeqCst)
    }
}

/// `count` operations that were each polled once by a task of its own.
fn waiting(ring: &Scheduler, count: usize) -> Vec<(Task, Op<Nop>)> {
    let polled = |_| {
        let (task, mut op) = (Task::new(), ring.start(Nop));
        assert!(task.poll(&mut op).is_pending());
        (task, op)
    };
    (0..count).map(polled).collect()
}

#[test]
fn many_more_operations_than_slots_all_end() -> Test {
    for slots in [1, 2, 8] {
        let ring = ring(slots)?;
        // One task waits for all of them, and polls all of them each time.
        let mut ops: Vec<_> = (0..300).map(|_| ring.start(Nop)).collect();
        let all = std::future::poll_fn(|cx| {
            ops.retain_mut(|op| !matches!(Pin::new(op).poll(cx), Poll::Ready(Ok(0))));
            if ops.is_empty() { Poll::Ready(()) } else { Poll::Pending }
        });
        block_on(&ring, all);
        // One after the other, with buffers.
        let file = SharedFd::new(std::fs::File::open("/dev/zero")?);
        let reads: Vec<_> = (0..50).map(|_| fs::read_at(&ring, &file, Vec::with_capacity(8), 0)).collect();
        for read in reads {
            let (result, buf) = block_on(&ring, read);
            assert_eq!((result?, buf), (8, vec![0; 8]));
        }
        assert_eq!(block_on(&ring, ring.start(Nop))?, 0, "the line is empty again");
    }
    Ok(())
}

#[test]
fn slots_go_to_those_that_wait_longest_and_a_new_operation_goes_behind() -> Test {
    let ring = ring(2)?;
    let mut ops = waiting(&ring, 5);
    ring.submit()?;
    assert_eq!(ops.iter().map(|(task, _)| task.woken()).collect::<Vec<_>>(), [true, true, false, false, false]);
    // Both are done: their slots are free once they were polled, and a new operation does not take one.
    for (task, op) in &mut ops[..2] {
        assert!(task.poll(op).is_ready());
    }
    let (late, mut newcomer) = (Task::new(), ring.start(Nop));
    assert!(late.poll(&mut newcomer).is_pending());
    ring.submit()?;
    assert_eq!(ops[2..].iter().map(|(task, _)| task.woken()).collect::<Vec<_>>(), [true, true, false]);
    assert!(!late.woken());
    // The two start, and the rest has to wait for them.
    for (task, op) in &mut ops[2..4] {
        assert!(task.poll(op).is_pending());
    }
    ring.submit()?;
    assert!(!ops[4].0.woken() && !late.woken());
    for (task, op) in &mut ops[2..4] {
        assert!(task.woken() && task.poll(op).is_ready());
    }
    // `park` does not sleep while it can wake one.
    ring.park()?;
    assert!(ops[4].0.woken() && late.woken());
    Ok(())
}

#[test]
fn one_that_is_woken_and_does_not_take_its_slot_holds_nobody_up() -> Test {
    let ring = ring(1)?;
    let mut ops = waiting(&ring, 4);
    let mut first = ops.remove(0);
    ring.submit()?;
    assert!(first.0.poll(&mut first.1).is_ready());
    // Each call wakes the next, as the slot is still free.
    for index in 0..3 {
        ring.submit()?;
        assert_eq!(ops.iter().position(|(task, _)| task.woken()), Some(index));
    }
    // The last one takes it. The others start over, behind each other.
    let (task, op) = &mut ops[2];
    assert!(task.poll(op).is_pending());
    ring.submit()?;
    assert!(task.poll(op).is_ready());
    for index in [1, 0] {
        let (task, op) = &mut ops[index];
        assert!(task.poll(op).is_pending());
        ring.submit()?;
        assert!(task.poll(op).is_ready());
    }
    Ok(())
}

#[test]
fn one_that_is_dropped_leaves_the_line() -> Test {
    let ring = ring(1)?;
    let mut ops = waiting(&ring, 3);
    let (task, op) = ops.remove(1);
    assert_eq!(Arc::strong_count(&task.0), 3, "one here, one in its waker, one in the line");
    drop(op);
    assert_eq!(Arc::strong_count(&task.0), 2);
    ring.submit()?;
    let (first, op) = &mut ops[0];
    assert!(first.poll(op).is_ready());
    ring.submit()?;
    assert!(ops[1].0.woken() && !task.woken());
    Ok(())
}

#[test]
fn a_task_that_always_has_more_to_do_does_not_starve_one_that_waits() -> Test {
    let ring = ring(2)?;
    let mut busy = waiting(&ring, 2);
    let mut op = pin!(async { ring.start(Nop).await });
    let task = Task::new();
    assert!(op.as_mut().poll(&mut Context::from_waker(&task.1)).is_pending());
    for _ in 0..5 {
        ring.submit()?;
        if op.as_mut().poll(&mut Context::from_waker(&task.1)).is_ready() {
            return Ok(());
        }
        for (task, op) in &mut busy {
            if task.woken() && task.poll(op).is_ready() {
                *op = ring.start(Nop);
                assert!(task.poll(op).is_pending());
            }
        }
    }
    Err(Failure::missing("a slot for the one that waits"))
}

#[test]
fn a_close_that_waits_happens_also_if_it_is_dropped() -> Test {
    let ring = ring(1)?;
    let _hour = ring.start(Hour::new());
    let (reader, writer) = pipe()?;
    let Ok(mut close) = SharedFd::new(OwnedFd::from(writer)).close(&ring) else { panic!("the only handle") };
    assert!(poll_once(&mut close).is_pending());
    drop(close);
    // The end of the file is seen only when the writer is closed.
    assert_eq!(io::read_to_string(reader)?, "");
    Ok(())
}

#[test]
fn a_buffer_that_waits_was_never_given_to_the_kernel() -> Test {
    let ring = ring(1)?;
    let _hour = ring.start(Hour::new());
    let (reader, _writer) = pipe()?;
    let (buf, freed) = Tracked::new(16);
    let mut read = ring.start(Read(SharedFd::new(OwnedFd::from(reader)), buf));
    assert!(poll_once(&mut read).is_pending());
    drop(read);
    assert!(freed.get());
    Ok(())
}

#[test]
fn a_ring_that_goes_wakes_those_that_wait_and_they_end_with_an_error() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(1).completions(1).shutdown_wait(Duration::from_secs(5)), ())?;
    let (_hour, never_polled) = (ring.start(Hour::new()), ring.start(Nop));
    let mut ops = waiting(&ring, 2);
    drop(ring);
    for (task, op) in &mut ops {
        assert!(task.woken());
        let Poll::Ready(ended) = task.poll(op) else { panic!("it waits for a ring that is gone") };
        assert_eq!(kind(ended), Some(ErrorKind::NotConnected));
    }
    let mut op = never_polled;
    assert!(matches!(poll_once(&mut op), Poll::Ready(Err(_))));
    Ok(())
}

#[test]
fn a_waiting_operation_is_not_seen_by_the_kernel() -> Test {
    let (ring, there) = (ring(1)?, Scheduler::new(4)?);
    let owner = Log::new(());
    let inbox = there.open_inbox(owner.clone())?;
    let _hour = ring.start(Hour::new());
    let mut message = ring.start(Message { ring: there.as_raw_fd(), user_data: inbox.user_data() });
    assert!(poll_once(&mut message).is_pending());
    ring.submit()?;
    there.park_timeout(Duration::from_millis(20))?;
    assert_eq!(owner.seen(), []);
    Ok(())
}

/// Looks whether a pipe can be read, for nobody.
struct Looks {
    ring: Handle,
    pipe: PipeReader,
    entry: Cell<(Token, Place)>,
}

impl Completions for Looks {
    fn completed(&self, completion: Completion) {
        if completion.last {
            self.ring.withdraw_slot(self.entry.get().1);
        }
    }
}

impl Idle for Looks {
    fn stop_if_idle(&self) -> bool {
        self.ring.cancel_or_later(self.entry.get().0);
        true
    }
}

/// Before the ring sleeps, once: fills the queue, and has a task wait for a slot.
#[derive(Default)]
struct Late {
    full: RefCell<Option<(PipeReader, Token)>>,
    task: RefCell<Option<(Arc<Flag>, Op<Nop>)>>,
}

impl Extension for Late {
    fn before_enter(&self, ring: &Handle) {
        let Some((pipe, inbox)) = &*self.full.borrow() else { return };
        if self.task.borrow().is_none() {
            // SAFETY: it points to no memory, and the pipe stays open as long as the ring.
            let queued = unsafe { ring.start_for_inbox(*inbox, opcode::PollAdd::new(Fd(pipe.as_raw_fd()), libc::POLLIN as u32).build()) };
            assert!(queued.is_ok());
            let (flag, mut op) = (Arc::new(Flag::default()), ring.start(Nop));
            assert!(Pin::new(&mut op).poll(&mut Context::from_waker(&Waker::from(flag.clone()))).is_pending());
            *self.task.borrow_mut() = Some((flag, op));
        }
    }
}

#[test]
fn an_entry_whose_cancel_found_no_room_is_still_stopped() -> Test {
    let settings = GkRingBuilder::new().entries(1).completions(2).timer_slot(false).full_queue_submits(0);
    let ring = Scheduler::build(&settings, Late::default())?;
    let ((pipe, _writer), (other, _other_writer)) = (pipe()?, pipe()?);
    let inbox = ring.open_inbox(Log::new(()))?;
    let looks = Rc::new(Looks { ring: (*ring).clone(), pipe, entry: Cell::new((inbox, Place::New)) });
    let entry = poll_multi(Target::Fd(looks.pipe.as_raw_fd()), libc::POLLIN as u32);
    // SAFETY: it points to no memory, and the owner keeps the pipe open.
    let token = unsafe { ring.start_entries([entry], Ends::Each, looks.clone()) }?;
    let owner = Rc::downgrade(&looks);
    looks.entry.set((token, ring.offer_slot(owner)));
    ring.submit()?;
    *ring.extension().full.borrow_mut() = Some((other, inbox));
    let start = Instant::now();
    loop {
        ring.park_timeout(Duration::from_secs(5))?;
        assert!(start.elapsed() < Duration::from_secs(5), "it slept with a cancel that the kernel was not told of");
        if ring.extension().task.borrow().as_ref().is_some_and(|(flag, _)| flag.0.load(SeqCst)) {
            return Ok(());
        }
    }
}
