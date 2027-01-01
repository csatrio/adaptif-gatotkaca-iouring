use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    io,
    io::ErrorKind::{self, Interrupted, InvalidInput, ResourceBusy, WouldBlock},
    rc::{Rc, Weak},
    time::Duration,
};

use gatotkaca_iouring_contracts::work::{Steps, WorkQueue};

use crate::cancels::Cancels;
use crate::idle::Offers;
use crate::line::Line;
use crate::pending::Pending;
use crate::submit::submit_all;
use crate::timers::Wakeups;

/// A ring that answers as it is told: each submit with the next error or with success, each reap with the next number.
struct Script {
    submits: RefCell<VecDeque<Result<(), ErrorKind>>>,
    reaps: RefCell<VecDeque<usize>>,
    /// The room there is after each submit.
    room: usize,
}

impl Steps for Script {
    fn room(&self) -> usize {
        self.room
    }

    fn submit(&self) -> io::Result<()> {
        let Some(answer) = self.submits.borrow_mut().pop_front() else { panic!("one submit too many") };
        answer.map_err(io::Error::from)
    }

    fn wait_for_room(&self) -> io::Result<()> {
        panic!("nothing takes the entries by itself");
    }

    fn reap(&self) -> usize {
        let Some(count) = self.reaps.borrow_mut().pop_front() else { panic!("one reap too many") };
        count
    }
}

fn script(room: usize, submits: &[Result<(), ErrorKind>], reaps: &[usize]) -> Script {
    Script { submits: RefCell::new(submits.iter().copied().collect()), reaps: RefCell::new(reaps.iter().copied().collect()), room }
}

fn pending(full_queue_submits: u32) -> Pending<()> {
    Pending {
        work: RefCell::default(),
        early: Cell::new(false),
        line: Line::default(),
        offers: Offers::new(true),
        cancels: Cancels::default(),
        timers: Rc::new(Wakeups::new(Duration::ZERO)),
        early_submits: Cell::new(0),
        full_queue_submits,
        sq_poll: false,
        extension: Weak::new(),
    }
}

impl Script {
    /// The whole script was played.
    fn done(&self) -> bool {
        self.submits.borrow().is_empty() && self.reaps.borrow().is_empty()
    }
}

#[test]
fn p3_a_submit_is_tried_again_only_while_reaping_brings_something() {
    for (submits, reaps, expected) in [
        (&[Ok(())][..], &[][..], Ok(())),
        (&[Err(ResourceBusy), Err(WouldBlock), Ok(())], &[3, 1], Ok(())),
        (&[Err(ResourceBusy), Err(ResourceBusy)], &[3, 0], Err(ResourceBusy)),
        (&[Err(WouldBlock)], &[0], Err(WouldBlock)),
        (&[Err(Interrupted)], &[], Ok(())),
        (&[Err(InvalidInput)], &[], Err(InvalidInput)),
    ] {
        let ring = script(0, submits, reaps);
        assert_eq!((submit_all(&ring).map_err(|error| error.kind()), ring.done()), (expected, true), "{submits:?}");
    }
}

#[test]
fn p2_room_is_made_only_as_often_as_set() {
    for (allowed, room, submits, expected) in [
        (0, 0, &[][..], Ok(())),
        (8, 2, &[Ok(())], Ok(())),
        (3, 1, &[Ok(()), Ok(()), Ok(())], Ok(())),
        (3, 2, &[Err(InvalidInput)], Err(InvalidInput)),
    ] {
        let ring = script(room, submits, &[]);
        let made = pending(allowed).make_room(&ring, 2).map_err(|error| error.kind());
        assert_eq!((made, ring.done()), (expected, true), "{allowed} {submits:?}");
    }
}
