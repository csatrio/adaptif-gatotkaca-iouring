//! Submit, park and the end of a ring: rows P4 to P7, P13 and P15 to P17 of docs/PARITY.md.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    cell::{Cell, RefCell},
    os::fd::{AsRawFd, OwnedFd},
    panic::{AssertUnwindSafe, catch_unwind},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::{
    completion::{Completion, Completions, Ends},
    work::Wait,
};
use gatotkaca_iouring_core::ring::{Handle, Op, SharedFd};
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler};
use io_uring::opcode;

#[test]
fn p4_submit_does_not_wait() -> Test {
    on_ring(|ring| {
        let mut hour = ring.start(Hour::new());
        let start = Instant::now();
        ring.submit()?;
        ring.submit()?;
        assert!(start.elapsed() < Duration::from_secs(1));
        assert!(poll_once(&mut hour).is_pending());
        Ok(())
    })
}

#[test]
fn p6_a_time_out_is_a_normal_return() -> Test {
    on_ring(|ring| {
        let start = Instant::now();
        ring.park_timeout(Duration::from_millis(30))?;
        assert!((30..5000).contains(&start.elapsed().as_millis()));
        Ok(())
    })
}

/// The kernel takes more seconds than an `i64` holds for a time that is over.
#[test]
fn a_timeout_without_an_end_waits_for_the_completion() -> Test {
    on_ring(|ring| {
        for timeout in [Duration::from_secs(i64::MAX as u64), Duration::from_secs(1 << 63), Duration::MAX] {
            let (reader, mut writer) = pipe()?;
            let mut read = ring.start(Read(SharedFd::new(OwnedFd::from(reader)), Vec::with_capacity(1)));
            assert!(poll_once(&mut read).is_pending());
            let late = std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(30));
                std::io::Write::write_all(&mut writer, b"x")
            });
            ring.park_timeout(timeout)?;
            assert!(poll_once(&mut read).is_ready(), "{timeout:?}");
            let Ok(written) = late.join() else { panic!("the writer panicked") };
            written?;
        }
        Ok(())
    })
}

#[test]
fn p7_a_signal_is_a_normal_return() -> Test {
    on_ring(|ring| {
        extern "C" fn nothing(_: libc::c_int) {}
        // SAFETY: a zeroed `sigaction` with a handler that does nothing; without `SA_RESTART`.
        unsafe {
            let mut action: libc::sigaction = std::mem::zeroed();
            action.sa_sigaction = nothing as extern "C" fn(libc::c_int) as usize;
            assert_eq!(libc::sigaction(libc::SIGUSR1, &action, std::ptr::null_mut()), 0);
        }
        // SAFETY: no arguments.
        let this = unsafe { libc::pthread_self() };
        let start = Instant::now();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                std::thread::sleep(Duration::from_millis(50));
                // SAFETY: the thread is alive: it waits for this scope.
                unsafe { libc::pthread_kill(this, libc::SIGUSR1) };
            });
            ring.park_timeout(Duration::from_secs(20))
        })?;
        assert!(start.elapsed() < Duration::from_secs(10));
        Ok(())
    })
}

thread_local! {
    /// For wakers, which cannot hold a handle: it is not `Send`.
    static HANDLE: RefCell<Option<Handle>> = const { RefCell::new(None) };
    static STARTED: RefCell<Vec<Op<Nop>>> = const { RefCell::new(Vec::new()) };
}

struct StartsOnWake;

impl Wake for StartsOnWake {
    fn wake(self: Arc<Self>) {
        let Some(handle) = HANDLE.with_borrow(Clone::clone) else { panic!("the test sets it") };
        STARTED.with_borrow_mut(|started| started.push(handle.start(Nop)));
        drop(handle.start(Hour::new()));
    }
}

#[test]
fn p13_a_waker_may_use_the_ring() -> Test {
    on_ring(|ring| {
        HANDLE.set(Some((*ring).clone()));
        let waker = Waker::from(Arc::new(StartsOnWake));
        let mut op = ring.start(Nop);
        assert!(std::pin::Pin::new(&mut op).poll(&mut Context::from_waker(&waker)).is_pending());
        ring.submit()?;
        let started = STARTED.take().pop().ok_or_else(|| Failure::missing("what the waker starts"))?;
        assert_eq!(block_on(ring, started)?, 0);
        HANDLE.set(None);
        Ok(())
    })
}

struct Panics;

impl Wake for Panics {
    fn wake(self: Arc<Self>) {
        panic!("a waker that panics");
    }
}

#[test]
fn p5_p15_a_panic_in_a_waker_loses_no_other_wake() -> Test {
    on_ring(|ring| {
        let flag = Arc::new(Flag(AtomicBool::new(false)));
        let (mut a, mut b) = (ring.start(Nop), ring.start(Nop));
        let (panics, good) = (Waker::from(Arc::new(Panics)), Waker::from(flag.clone()));
        assert!(std::pin::Pin::new(&mut a).poll(&mut Context::from_waker(&panics)).is_pending());
        assert!(std::pin::Pin::new(&mut b).poll(&mut Context::from_waker(&good)).is_pending());
        assert!(catch_unwind(AssertUnwindSafe(|| ring.submit())).is_err());
        assert!(!flag.0.load(SeqCst));
        // Nothing is in flight: if this slept, it would never return.
        ring.park()?;
        assert!(flag.0.load(SeqCst));
        Ok(())
    })
}

/// What a panic leaves is work, and not a completion for which the kernel is asked to wait.
#[test]
fn p15_after_a_panic_park_does_not_wait_for_more_completions() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(4).wait(Wait { completions: 3, ..Wait::default() }), ())?;
    let flag = Arc::new(Flag(AtomicBool::new(false)));
    let (mut a, mut b) = (ring.start(Nop), ring.start(Nop));
    let (panics, good) = (Waker::from(Arc::new(Panics)), Waker::from(flag.clone()));
    assert!(std::pin::Pin::new(&mut a).poll(&mut Context::from_waker(&panics)).is_pending());
    assert!(std::pin::Pin::new(&mut b).poll(&mut Context::from_waker(&good)).is_pending());
    assert!(catch_unwind(AssertUnwindSafe(|| ring.submit())).is_err());
    let start = Instant::now();
    ring.park_timeout(Duration::from_secs(10))?;
    assert!(flag.0.load(SeqCst) && start.elapsed() < Duration::from_secs(5), "{:?}", start.elapsed());
    Ok(())
}

/// The owner of four entries, which writes down the number of each: `first` and the three after it.
struct Four {
    first: u32,
    seen: Rc<RefCell<Vec<u32>>>,
    then: Then,
}

/// What an owner does when it hears of its first entry.
enum Then {
    Nothing,
    Panic,
    /// Start four groups more, which take the numbers from 4 on.
    Start(Handle),
    /// Drive the ring it is called from.
    Submit(Rc<Scheduler>, Rc<Cell<bool>>),
}

fn start_four(ring: &Handle, first: u32, seen: &Rc<RefCell<Vec<u32>>>, then: Then) -> std::io::Result<()> {
    let owner = Rc::new(Four { first, seen: seen.clone(), then });
    // SAFETY: the entries point to nothing, and have one completion each.
    unsafe { ring.start_entries([(); 4].map(|()| opcode::Nop::new().build()), Ends::Each, owner) }.map(drop)
}

impl Completions for Four {
    fn completed(&self, completion: Completion) {
        self.seen.borrow_mut().push(self.first + u32::from(completion.entry));
        if completion.entry > 0 {
            return;
        }
        match &self.then {
            Then::Nothing => {}
            Then::Panic => panic!("an owner that panics"),
            Then::Start(ring) => {
                for first in [4, 8, 12, 16] {
                    let started = start_four(ring, first, &self.seen, Then::Nothing);
                    assert!(started.is_ok(), "{started:?}");
                }
            }
            Then::Submit(ring, worked) => worked.set(ring.submit().is_ok()),
        }
    }
}

/// The work of the first completion starts so much that the completion queue overflows: the kernel keeps what does not fit.
#[test]
fn p14_work_that_overflows_the_ring_keeps_the_order_and_waits_for_the_next_call() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(4).completions(8), ())?;
    let seen = Rc::new(RefCell::default());
    start_four(&ring, 0, &seen, Then::Start((*ring).clone()))?;
    ring.submit()?;
    assert_eq!(seen.borrow()[..], [0, 1, 2, 3], "only what was there when the call began");
    for _ in 0..4 {
        ring.submit()?;
    }
    assert_eq!(seen.borrow()[..], (0..20).collect::<Vec<_>>());
    Ok(())
}

/// What a panic left is in the queue of the scheduler, and what came after it in the ring.
#[test]
fn p14_what_a_panic_left_comes_before_what_is_newer() -> Test {
    on_ring(|ring| {
        let seen = Rc::new(RefCell::default());
        start_four(ring, 0, &seen, Then::Panic)?;
        assert!(catch_unwind(AssertUnwindSafe(|| ring.submit())).is_err());
        assert_eq!(seen.borrow()[..], [0]);
        start_four(ring, 4, &seen, Then::Nothing)?;
        ring.submit()?;
        assert_eq!(seen.borrow()[..], (0..8).collect::<Vec<_>>());
        Ok(())
    })
}

#[test]
fn work_may_drive_the_ring_it_comes_from() -> Test {
    let ring = Rc::new(Scheduler::new(4)?);
    let (seen, worked) = (Rc::new(RefCell::default()), Rc::new(Cell::new(false)));
    start_four(&ring, 0, &seen, Then::Submit(ring.clone(), worked.clone()))?;
    ring.submit()?;
    assert!(worked.get());
    assert_eq!((&seen.borrow()[..], Rc::strong_count(&ring)), (&[0, 1, 2, 3][..], 1));
    Ok(())
}

#[test]
fn p16_p17_dropping_the_ring_ends_what_waits() -> Test {
    let ring = Scheduler::new(4)?;
    let (reader, _writer) = pipe()?;
    let (buf, freed) = Tracked::new(16);
    let mut read = ring.start(Read(SharedFd::new(OwnedFd::from(reader)), buf));
    let flag = Arc::new(Flag(AtomicBool::new(false)));
    let waker = Waker::from(flag.clone());
    assert!(std::pin::Pin::new(&mut read).poll(&mut Context::from_waker(&waker)).is_pending());
    let (dropped, dropped_freed) = Tracked::new(16);
    let (other, _other_writer) = pipe()?;
    drop(ring.start(Read(SharedFd::new(OwnedFd::from(other)), dropped)));
    let start = Instant::now();
    drop(ring);
    assert!(start.elapsed() < Duration::from_secs(1));
    assert!(flag.0.load(SeqCst) && dropped_freed.get() && !freed.get());
    let Poll::Ready((result, _buf)) = poll_once(&mut read) else { panic!("not ended") };
    assert_eq!(errno(result), Some(libc::ECANCELED));
    Ok(())
}

#[test]
fn p16_a_panic_while_the_ring_is_dropped_still_closes_it() -> Test {
    let ring = Scheduler::new(4)?;
    let handle = (*ring).clone();
    let mut hour = ring.start(Hour::new());
    let waker = Waker::from(Arc::new(Panics));
    assert!(std::pin::Pin::new(&mut hour).poll(&mut Context::from_waker(&waker)).is_pending());
    assert!(catch_unwind(AssertUnwindSafe(|| drop(ring))).is_err());
    assert_eq!(handle.as_raw_fd(), -1);
    assert_eq!(
        errno(match poll_once(&mut hour) {
            Poll::Ready(result) => result,
            Poll::Pending => panic!("not ended"),
        }),
        Some(libc::ECANCELED)
    );
    Ok(())
}

#[test]
fn a_message_that_came_before_the_ring_is_dropped_is_delivered() -> Test {
    let (here, there) = (Scheduler::new(8)?, Scheduler::new(8)?);
    let owner = Log::new(());
    let inbox = here.open_inbox(owner.clone())?;
    block_on(&there, there.start(Message { ring: here.as_raw_fd(), user_data: inbox.user_data() }))?;
    drop(here);
    assert_eq!((owner.seen(), Rc::strong_count(&owner)), (vec![(0, 42, false)], 1));
    Ok(())
}
