//! A ring driven without a scheduler, through the public methods of `Ring` only: the core needs nothing of `gk-ring-scheduler`.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

mod common;

use std::{
    cell::RefCell,
    io,
    os::fd::{AsRawFd, OwnedFd},
    rc::Rc,
    task::{Poll, Waker},
    time::Duration,
};

use common::{Hour, Nop, Read, Test, Tracked, errno, pipe, poll_once};
use gk_ring_core::ring::{GkRingBuilder, Ring, SharedFd, TaskRun, Wait, Work, WorkQueue};

/// Keeps the work in a list.
#[derive(Default)]
struct List(RefCell<Vec<Work>>);

impl WorkQueue for List {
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
    ring.submit_and_wait(Wait::default(), None)?;
    assert!(poll_once(&mut nop).is_pending(), "nothing is taken off the queue before `reap`");
    assert_eq!((ring.reap(), list.run()), (1, 1));
    assert!(matches!(poll_once(&mut nop), Poll::Ready(Ok(0))));
    assert_eq!(ring.reap(), 0);
    // Nothing is in flight: the time ends the wait.
    ring.submit_and_wait(Wait::default(), Some(Duration::from_millis(1)))?;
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
        ring.submit_and_wait(Wait::default(), Some(Duration::from_secs(5)))?;
        ring.reap();
        list.run();
    }
    let Poll::Ready(result) = poll_once(&mut hour) else { panic!("not ended") };
    assert_eq!(errno(result), Some(libc::ECANCELED));
    ring.close();
    assert_eq!((ring.as_raw_fd(), ring.needs_submit(), ring.reap()), (-1, false, 0));
    ring.close();
    Ok(())
}

#[test]
fn dropping_a_ring_with_work_in_flight_frees_nothing() -> Test {
    let (ring, _list) = ring()?;
    let (reader, _writer) = pipe()?;
    let (buf, freed) = Tracked::new(16);
    let read = ring.start(Read(SharedFd::new(OwnedFd::from(reader)), buf));
    ring.submit()?;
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
