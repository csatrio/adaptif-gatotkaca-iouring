//! A ring driven without a scheduler, through the public methods of `Ring` only: the core needs nothing of `gatotkaca-iouring-scheduler`.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

mod common;

use adaptif_gatotkaca_timers::contracts::{Deadline, TimerError, Timers};
use std::{
    cell::{Cell, RefCell},
    io,
    os::fd::{AsRawFd, OwnedFd},
    pin::{Pin, pin},
    rc::Rc,
    task::{Context, Poll, Waker},
    time::Duration,
};

use common::{Hour, Log, Nop, Read, Test, Tracked, errno, pipe, poll_once};
#[cfg(kernel = "5.13")]
use gatotkaca_iouring_contracts::{
    builder::{GkRingBuilder, IoPoll, SqPoll, TaskRun},
    completion::Ends,
    errors::RingError,
    work::{Missed, Place, Reaped, Steps, Wait, Work, WorkQueue},
};
use gatotkaca_iouring_core::ring::{Ring, SharedFd};
use io_uring::{opcode, squeue::Flags, types::Timespec};

/// Keeps the work in a list.
#[derive(Default)]
struct List(RefCell<Vec<Work>>, RefCell<Vec<u64>>);

impl WorkQueue for List {
    fn cancel_later(&self, id: u64, _missed: Missed) {
        self.1.borrow_mut().push(id);
    }

    fn push(&self, work: Work) {
        self.0.borrow_mut().push(work);
    }
}

impl List {
    /// Do the work; returns how much there was.
    fn run(&self) -> usize {
        self.0.take().into_iter().map(|work| work.run(|waker, _res| Waker::wake(waker))).count()
    }
}

fn ring() -> io::Result<(Ring, Rc<List>)> {
    let list = Rc::new(List::default());
    Ok((Ring::build(&GkRingBuilder::new().entries(4), list.clone())?, list))
}

#[test]
fn one_round() -> Test {
    let (ring, list) = ring()?;
    assert!(!ring.needs_submit());
    let mut nop = ring.start(Nop);
    assert!(ring.needs_submit() && poll_once(&mut nop).is_pending());
    ring.submit_and_wait(Wait::default(), Duration::MAX)?;
    assert!(poll_once(&mut nop).is_pending(), "nothing is taken off the queue before `reap`");
    assert_eq!((ring.reap(), list.run()), (1, 1));
    assert!(matches!(poll_once(&mut nop), Poll::Ready(Ok(0))));
    assert_eq!(ring.reap(), 0);
    // Nothing is in flight: the time ends the wait.
    ring.submit_and_wait(Wait::default(), Duration::from_millis(1))?;
    Ok(())
}

#[test]
fn a_wait_leaves_the_queue_alone_and_ends_with_a_completion() -> Test {
    let (ring, list) = ring()?;
    let (reader, mut writer) = pipe()?;
    let mut read = ring.start(Read(SharedFd::new(reader), Vec::with_capacity(4)));
    assert!(poll_once(&mut read).is_pending());
    ring.submit()?;
    let _queued = ring.start(Nop);
    let start = std::time::Instant::now();
    ring.wait(Wait::default(), Duration::from_millis(10))?;
    assert!(start.elapsed() >= Duration::from_millis(10));
    let thread = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(20));
        io::Write::write_all(&mut writer, b"now")
    });
    ring.wait(Wait::default(), Duration::MAX)?;
    assert_eq!((ring.reap(), list.run()), (1, 1), "the read, and not what is queued");
    assert!(poll_once(&mut read).is_ready());
    assert_eq!(ring.backlog().entries, 1);
    common::join(thread)??;
    ring.close();
    assert_eq!(common::kind(ring.wait(Wait::default(), Duration::MAX)), Some(io::ErrorKind::NotConnected));
    Ok(())
}

#[test]
fn one_completion_at_a_time() -> Test {
    let (ring, list) = ring()?;
    assert!(matches!(ring.reap_one(), Reaped::Empty));
    // The second has no waker yet: its completion leaves nothing to do.
    let (mut first, mut second) = (ring.start(Nop), ring.start(Nop));
    assert!(poll_once(&mut first).is_pending());
    ring.submit_and_wait(Wait { completions: 2, ..Wait::default() }, Duration::MAX)?;
    assert_eq!(ring.completions(), 2);
    assert!(matches!(ring.reap_one(), Reaped::Work(Work::Wake(_, 0))));
    assert_eq!(ring.completions(), 1);
    assert!(poll_once(&mut first).is_ready() && poll_once(&mut second).is_pending());
    assert!(matches!(ring.reap_one(), Reaped::Work(Work::Wake(..))), "it has a waker since that poll");
    assert!(poll_once(&mut second).is_ready());
    let mut third = ring.start(Nop);
    ring.submit_and_wait(Wait::default(), Duration::MAX)?;
    assert!(matches!(ring.reap_one(), Reaped::Nothing));
    assert!(poll_once(&mut third).is_ready());
    assert_eq!((ring.completions(), list.run()), (0, 0), "nothing goes to the `WorkQueue`");
    let _late = ring.start(Nop);
    ring.submit_and_wait(Wait::default(), Duration::MAX)?;
    ring.close();
    assert!(ring.completions() == 0 && matches!(ring.reap_one(), Reaped::Empty));
    Ok(())
}

#[test]
fn shutting_down_and_closing() -> Test {
    let (ring, list) = ring()?;
    let mut hour = ring.start(Hour::new());
    assert_eq!(ring.shut_down(), 1);
    let Poll::Ready(refused) = poll_once(&mut ring.start(Nop)) else { panic!("not refused") };
    assert!(refused.is_err());
    while ring.shut_down() > 0 {
        ring.submit_and_wait(Wait::default(), Duration::from_secs(5))?;
        ring.reap();
        list.run();
    }
    let Poll::Ready(result) = poll_once(&mut hour) else { panic!("not ended") };
    assert_eq!(errno(result), Some(libc::ECANCELED));
    assert_eq!(ring.close(), 0);
    assert_eq!((ring.as_raw_fd(), ring.needs_submit(), ring.reap()), (-1, false, 0));
    ring.close();
    Ok(())
}

/// The kernel finds nothing between two entries of a chain. Whoever drives the ring hears of it, and asks again.
#[test]
fn a_cancel_that_missed_is_told_and_can_be_asked_again() -> Test {
    static HOUR: Timespec = Timespec::new().sec(3600);
    let (ring, list) = ring()?;
    let log = Log::new(());
    let entries = [opcode::Nop::new().build().flags(Flags::IO_LINK), opcode::Timeout::new(&raw const HOUR).build()];
    // SAFETY: the time is static, and each entry has one completion.
    let token = unsafe { ring.start_entries(entries, Ends::Each, log.clone()) }?;
    ring.cancel(token)?;
    let mut asked = 0;
    for _ in 0..10 {
        ring.submit_and_wait(Wait::default(), Duration::from_millis(50))?;
        ring.reap();
        list.run();
        for id in list.1.take() {
            ring.cancel_again(id)?;
            asked += 1;
        }
    }
    assert_eq!((log.seen(), asked > 0), (vec![(0, 0, false), (1, -libc::ECANCELED, true)], true));
    Ok(())
}

#[test]
fn dropping_a_ring_with_work_in_flight_frees_nothing() -> Test {
    let (ring, _list) = ring()?;
    let (reader, _writer) = pipe()?;
    let (buf, freed) = Tracked::new(16);
    let read = ring.start(Read(SharedFd::new(OwnedFd::from(reader)), buf));
    ring.submit()?;
    assert_eq!((ring.close(), ring.close()), (1, 0), "the kernel is not done with the read");
    drop(ring);
    drop(read);
    assert!(!freed.get(), "the kernel may still write to it");
    Ok(())
}

#[test]
fn only_a_deferred_completion_waits_to_be_asked_for() -> Test {
    for (task_run, comes_by_itself) in [(TaskRun::Deferred, false), (TaskRun::Cooperative, true), (TaskRun::Immediate, true)] {
        let ring = Ring::build(&GkRingBuilder::new().task_run(task_run), Rc::new(List::default()))?;
        let (reader, mut writer) = pipe()?;
        let _read = ring.start(Read(SharedFd::new(OwnedFd::from(reader)), Vec::with_capacity(1)));
        ring.submit()?;
        // The write makes the read complete, without a call into the ring.
        std::io::Write::write_all(&mut writer, b"x")?;
        assert_eq!((ring.reap() == 1, ring.needs_submit()), (comes_by_itself, !comes_by_itself), "{task_run:?}");
        ring.submit()?;
        ring.reap();
        assert!(!ring.needs_submit());
    }
    Ok(())
}

#[test]
fn a_full_queue_refuses_and_nothing_is_submitted_unasked() -> Test {
    let (ring, list) = ring()?;
    let mut hours: Vec<_> = (0..4).map(|_| ring.start(Hour::new())).collect();
    assert_eq!(ring.room(), 0);
    let Poll::Ready(refused) = poll_once(&mut ring.start(Nop)) else { panic!("not refused") };
    assert_eq!(errno(refused), Some(libc::EBUSY));
    // Without room for the cancel the timer goes on, and that is left to do.
    drop(hours.pop());
    assert_eq!(list.1.take().len(), 1);
    assert_eq!((ring.room(), ring.shut_down()), (0, 4), "nothing left the queue");
    // Room comes only when the caller submits: first the timers go, then their cancels.
    ring.submit()?;
    assert_eq!((ring.room(), ring.shut_down(), ring.room()), (4, 4, 0));
    while ring.shut_down() > 0 {
        ring.submit_and_wait(Wait::default(), Duration::from_secs(5))?;
        ring.reap();
        list.run();
    }
    Ok(())
}

#[test]
fn without_a_line_an_operation_that_finds_no_slot_is_refused() -> Test {
    let list = Rc::new(List::default());
    let ring = Ring::build(&GkRingBuilder::new().entries(4).completions(4), list.clone())?;
    let mut nops: Vec<_> = (0..4).map(|_| ring.start(Nop)).collect();
    ring.submit()?;
    ring.reap();
    assert_eq!((ring.room(), ring.free_slots(9)), (4, 0), "what is done takes a slot until its future was polled");
    let Poll::Ready(refused) = poll_once(&mut ring.start(Nop)) else { panic!("not refused") };
    assert_eq!(refused.err().map(|error| error.kind()), Some(io::ErrorKind::OutOfMemory));
    assert!(poll_once(&mut nops[2]).is_ready());
    assert_eq!((ring.free_slots(9), ring.free_slots(0)), (1, 0));
    assert!(poll_once(&mut ring.start(Nop)).is_pending());
    Ok(())
}

/// Lets everything wait, and panics when something waits no longer.
struct Panics;

impl WorkQueue for Panics {
    fn push(&self, work: Work) {
        drop(work);
    }

    fn wait_in_line(&self, _place: Place, _waker: &Waker) -> Result<Place, RingError> {
        Ok(Place::Number(7))
    }

    fn leave_line(&self, place: Place) {
        assert_ne!(place, Place::Number(7), "on purpose");
    }
}

#[test]
fn a_scheduler_that_panics_frees_nothing_the_kernel_uses() -> Test {
    let ring = Ring::build(&GkRingBuilder::new().entries(1).completions(1), Rc::new(Panics))?;
    let first = ring.start(Nop);
    ring.submit()?;
    let (reader, _writer) = pipe()?;
    let (buf, freed) = Tracked::new(16);
    let mut read = ring.start(Read(SharedFd::new(OwnedFd::from(reader)), buf));
    assert!(poll_once(&mut read).is_pending());
    ring.reap();
    drop(first);
    assert_eq!(ring.free_slots(1), 1);
    let polled = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| poll_once(&mut read).is_pending()));
    assert_eq!((polled.is_err(), ring.free_slots(1)), (true, 0), "it panicked after the read had started");
    drop(read);
    assert!(!freed.get(), "the read is in the queue of the kernel");
    Ok(())
}

/// Makes room when asked, and counts how often that is.
#[derive(Default)]
struct Roomy(List, Cell<usize>);

impl WorkQueue for Roomy {
    fn push(&self, work: Work) {
        self.0.push(work);
    }

    fn make_room(&self, ring: &dyn Steps, entries: usize) -> io::Result<()> {
        assert!(ring.room() < entries);
        self.1.set(self.1.get() + 1);
        ring.submit()?;
        // The state of the ring is free, and one step does one thing.
        assert_eq!((ring.room(), ring.reap()), (4, 4));
        Ok(())
    }
}

#[test]
fn a_full_queue_asks_for_room_once() -> Test {
    let queue = Rc::new(Roomy::default());
    let ring = Ring::build(&GkRingBuilder::new().entries(4), queue.clone())?;
    let mut nops: Vec<_> = (0..12).map(|_| ring.start(Nop)).collect();
    assert_eq!(queue.1.get(), 2);
    ring.submit()?;
    ring.reap();
    assert!(nops.iter_mut().all(|nop| matches!(poll_once(nop), Poll::Ready(Ok(0)))));
    Ok(())
}

#[test]
#[cfg(kernel = "5.13")]
fn waiting_for_room_ends_when_the_thread_of_the_kernel_took_entries() -> Test {
    let idle = Duration::from_millis(50);
    let ring = Ring::build(&GkRingBuilder::new().entries(4).sq_poll(SqPoll::On { idle }), Rc::new(List::default()))?;
    for round in 0..2000 {
        // The answers of the last round came before the room of its entries was free again: some of these can be refused.
        let mut nops = [(); 4].map(|()| ring.start(Nop));
        let started: usize = nops.iter_mut().map(|nop| usize::from(poll_once(nop).is_pending())).sum();
        ring.submit()?;
        ring.wait_for_room()?;
        assert!(ring.room() > 0, "round {round}");
        let mut done = 0;
        while done < started {
            ring.submit_and_wait(Wait::default(), Duration::MAX)?;
            done += ring.reap();
        }
    }
    // Without such a thread there is nothing to wait for.
    let ring = Ring::build(&GkRingBuilder::new().entries(1), Rc::new(List::default()))?;
    let _nop = ring.start(Nop);
    ring.wait_for_room()?;
    assert_eq!(ring.room(), 0);
    Ok(())
}

#[test]
#[cfg(kernel = "5.13")]
fn a_ring_that_asks_the_device_always_has_a_reason_to_enter_the_kernel() -> Test {
    let sq_poll = SqPoll::On { idle: Duration::from_millis(1) };
    for (settings, expected) in [
        (GkRingBuilder::new(), false),
        (GkRingBuilder::new().io_poll(IoPoll::Spin), true),
        (GkRingBuilder::new().io_poll(IoPoll::Hybrid), true),
        // Its thread asks the device.
        (GkRingBuilder::new().io_poll(IoPoll::Spin).sq_poll(sq_poll), false),
    ] {
        let ring = Ring::build(&settings, Rc::new(List::default()))?;
        assert_eq!(ring.needs_submit(), expected, "{settings:?}");
        ring.close();
        assert!(!ring.needs_submit());
    }
    Ok(())
}

#[test]
fn entries_for_an_inbox_need_no_slot_and_nobody_waits_for_them() -> Test {
    let list = Rc::new(List::default());
    let ring = Ring::build(&GkRingBuilder::new().entries(2).completions(2), list.clone())?;
    let owner = Log::new(());
    let inbox = ring.open_inbox(owner.clone())?;
    let other = ring.open_inbox(Log::new(()))?;
    assert_eq!(ring.free_slots(1), 0);
    let nop = || opcode::Nop::new().build();
    // SAFETY: no pointers and no files.
    let start = |token| unsafe { ring.start_for_inbox(token, nop()) };
    start(inbox)?;
    start(inbox)?;
    assert_eq!(errno(start(inbox)), Some(libc::EBUSY), "nobody makes room here");
    ring.submit()?;
    assert_eq!((ring.reap(), list.run()), (2, 2));
    assert_eq!(owner.seen(), [(0, 0, false); 2]);
    // Only an inbox that is open.
    ring.close_inbox(inbox);
    // SAFETY: no pointers and no files.
    let token = unsafe { ring.start_entries([nop()], Ends::Each, Log::new(())) }?;
    for wrong in [inbox, token] {
        assert_eq!(start(wrong).map_err(|error| error.kind()), Err(io::ErrorKind::InvalidInput));
    }
    assert_eq!(ring.shut_down(), 1);
    assert_eq!(start(other).map_err(|error| error.kind()), Err(io::ErrorKind::NotConnected));
    ring.close();
    assert_eq!(start(other).map_err(|error| error.kind()), Err(io::ErrorKind::NotConnected));
    Ok(())
}

#[test]
fn a_ring_nobody_keeps_timers_for_refuses_them() -> Test {
    let (ring, _list) = ring()?;
    let mut timer = pin!(ring.timer(Deadline::Never));
    assert_eq!(Pin::as_mut(&mut timer).poll(&mut Context::from_waker(Waker::noop())), Poll::Ready(Err(TimerError::Unsupported)));
    Ok(())
}
