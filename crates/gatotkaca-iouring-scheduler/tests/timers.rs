//! The timers of a ring: who ends its sleep, and when.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    cell::{Cell, RefCell},
    io::ErrorKind,
    os::fd::AsRawFd,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    pin::pin,
    rc::Rc,
    sync::Arc,
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::{completion::Ends, work::Wait};
use gatotkaca_iouring_core::ring::Handle;
use gatotkaca_iouring_scheduler::timers::{Deadline, Sleep, sleep, sleep_until};
use gatotkaca_iouring_scheduler::{Extension, GkRingBuilder, IoPoll, Round, Scheduler, SqPoll, TaskRun};
use io_uring::{
    opcode,
    types::{CancelBuilder, Fd},
};

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

/// Counts the rounds of a ring, and the completions.
#[derive(Default)]
struct Rounds {
    count: Cell<usize>,
    completions: Cell<usize>,
}

impl Extension for Rounds {
    fn after_reap(&self, _ring: &Handle, round: Round) {
        self.count.set(self.count.get() + 1);
        self.completions.set(self.completions.get() + round.completions);
    }
}

#[test]
fn timers_end_the_sleep_in_order_on_every_kind_of_ring() -> Test {
    let new = || GkRingBuilder::new().entries(8);
    for settings in [
        new(),
        new().timer_slot(false),
        new().task_run(TaskRun::Immediate),
        new().task_run(TaskRun::Cooperative),
        new().sq_poll(SqPoll::On { idle: ms(1) }),
        // The sleep asks for more completions than ever come.
        new().wait(Wait { completions: 5, at_most: Duration::ZERO }),
        new().timer_tick(Duration::from_micros(10)),
        // It does not sleep, and has no timer of the kernel.
        new().io_poll(IoPoll::Spin),
    ] {
        let ring = Scheduler::build(&settings, ())?;
        let (start, order) = (Instant::now(), RefCell::new(Vec::new()));
        // The next is registered while the ring waits for a later one, too.
        let times = [70, 3, 20, 21, 0, 45];
        let mut sleeps: Vec<_> = times.iter().map(|time| Some(Box::pin(sleep(&*ring, ms(*time))))).collect();
        block_on(
            &ring,
            std::future::poll_fn(|cx| {
                let before = order.borrow().len();
                for (slot, time) in sleeps.iter_mut().zip(times) {
                    if let Some(sleep) = slot
                        && let Poll::Ready(result) = pin!(sleep).poll(cx)
                    {
                        assert!(result.is_ok() && start.elapsed() >= ms(time), "{time} after {:?}", start.elapsed());
                        order.borrow_mut().push(time);
                        *slot = None;
                    }
                }
                // On a busy machine two can be over at once, and have no order.
                order.borrow_mut()[before..].sort_unstable();
                if sleeps.iter().all(Option::is_none) { Poll::Ready(()) } else { Poll::Pending }
            }),
        );
        assert_eq!(order.take(), [0, 3, 20, 21, 45, 70], "{settings:?}");
        assert!(start.elapsed() < ms(1000), "{:?}, {settings:?}", start.elapsed());
    }
    Ok(())
}

#[test]
fn the_kernel_is_told_seldom_and_a_ring_without_timers_sleeps_quietly() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new(), Rounds::default())?;
    let handle: &Handle = &ring;
    // Taken back before they are due, as most limits are.
    let mut keeps = Box::pin(sleep(handle, ms(20)));
    assert!(poll_once(&mut keeps).is_pending());
    ring.park_timeout(ms(1))?;
    assert_eq!(ring.backlog().entries, 0);
    for _ in 0..1000 {
        assert!(poll_once(&mut Box::pin(sleep(handle, ms(500)))).is_pending());
        ring.submit()?;
        assert_eq!(ring.backlog().entries, 0, "nothing to tell");
    }
    drop(keeps);
    // The timer of the kernel goes off once for nothing, and is quiet then.
    ring.extension().completions.set(0);
    let start = Instant::now();
    while start.elapsed() < ms(200) {
        ring.park_timeout(ms(200))?;
    }
    assert_eq!(ring.extension().completions.get(), 1);
    // A long one takes a few rounds on its way, and not one for each tick.
    ring.extension().count.set(0);
    block_on(&ring, sleep(handle, ms(300)))?;
    assert!(ring.extension().count.get() <= 8, "{} rounds", ring.extension().count.get());
    Ok(())
}

#[test]
fn a_ring_that_never_sleeps_has_timers_too() -> Test {
    for task_run in [TaskRun::Deferred, TaskRun::Immediate] {
        // Before the kernel was told of them, and after.
        for park_first in [false, true] {
            let ring = Scheduler::build(&GkRingBuilder::new().task_run(task_run), ())?;
            let mut sleep = Box::pin(sleep(&*ring, ms(10)));
            assert!(poll_once(&mut sleep).is_pending());
            if park_first {
                ring.park_timeout(ms(1))?;
            }
            let start = Instant::now();
            while poll_once(&mut sleep).is_pending() {
                assert!(start.elapsed() < ms(2000));
                ring.submit()?;
            }
        }
    }
    Ok(())
}

#[test]
fn timers_go_on_when_that_of_the_kernel_is_ended() -> Test {
    let ring = Scheduler::new(8)?;
    for time in [5, 30] {
        let mut sleep = Box::pin(sleep(&*ring, ms(time)));
        assert!(poll_once(&mut sleep).is_pending());
        ring.park_timeout(ms(1))?;
        // Somebody cancels everything on the ring.
        let all = opcode::AsyncCancel2::new(CancelBuilder::any().all()).build();
        let log = Log::new(());
        // SAFETY: no pointers and no files.
        unsafe { ring.start_entries([all], Ends::Each, log.clone()) }?;
        log.wait(&ring, 1)?;
        assert_eq!(log.seen(), [(0, 1, true)], "it was there");
        block_on(&ring, sleep)?;
    }
    Ok(())
}

#[test]
fn a_timer_that_moves_keeps_its_task() -> Test {
    on_ring(|ring| {
        for (first, second) in [(500, 10), (10, 40)] {
            let flag = Arc::new(Flag::default());
            let waker = Waker::from(flag.clone());
            let (start, mut sleep) = (Instant::now(), Box::pin(sleep(&**ring, ms(first))));
            assert!(pin!(&mut sleep).poll(&mut Context::from_waker(&waker)).is_pending());
            // The kernel knows of the first.
            ring.park_timeout(ms(1))?;
            sleep.as_mut().reset(Deadline::At(start + ms(second)));
            while !flag.0.load(std::sync::atomic::Ordering::SeqCst) {
                assert!(start.elapsed() < ms(400));
                ring.park_timeout(ms(400))?;
            }
            assert!(start.elapsed() >= ms(second));
            // Woken, and moved again before it was polled.
            sleep.as_mut().reset(Deadline::after(ms(5)));
            assert!(poll_once(&mut sleep).is_pending());
            block_on(ring, &mut sleep)?;
            // Ended, and used again.
            let again = Instant::now();
            sleep.as_mut().reset(again + ms(5));
            block_on(ring, &mut sleep)?;
            assert!(again.elapsed() >= ms(5));
        }
        Ok(())
    })
}

#[test]
fn a_ring_that_goes_wakes_those_that_sleep_and_says_so() -> Test {
    let ring = Scheduler::new(8)?;
    let handle = (*ring).clone();
    let (flag, start) = (Arc::new(Flag::default()), Instant::now());
    let waker = Waker::from(flag.clone());
    let mut sleeps = [ms(3), ms(3_600_000), Duration::MAX].map(|time| Box::pin(sleep(&handle, time)));
    for sleep in &mut sleeps {
        assert!(pin!(sleep).poll(&mut Context::from_waker(&waker)).is_pending());
    }
    ring.submit()?;
    std::thread::sleep(ms(5));
    drop(ring);
    assert!(start.elapsed() < ms(500), "there is nothing to wait for");
    assert!(flag.0.load(std::sync::atomic::Ordering::SeqCst));
    let ended = sleeps.each_mut().map(|sleep| match poll_once(sleep) {
        Poll::Ready(result) => kind(result),
        Poll::Pending => panic!("nobody would wake it"),
    });
    assert_eq!(ended, [None, Some(ErrorKind::NotConnected), Some(ErrorKind::NotConnected)], "the first was over");
    sleeps[1].as_mut().reset(Deadline::after(ms(1)));
    let Poll::Ready(result) = poll_once(&mut Box::pin(sleep(&handle, ms(50)))) else { panic!("nobody would wake it") };
    assert_eq!(kind(result), Some(ErrorKind::NotConnected));
    Ok(())
}

thread_local! {
    static RING: RefCell<Option<Rc<Scheduler>>> = const { RefCell::new(None) };
    static LOOKS: Cell<usize> = const { Cell::new(0) };
}

/// A task whose waker uses the timers and the ring whenever it runs: neither may be borrowed then.
struct Nosy;

impl Nosy {
    fn look() {
        if let Some(ring) = RING.with_borrow(Clone::clone)
            && LOOKS.get() < 100
        {
            LOOKS.set(LOOKS.get() + 1);
            assert!(poll_once(&mut Box::pin(sleep(&**ring, ms(1)))).is_pending());
            let _ = ring.park_timeout(Duration::from_micros(10));
        }
    }
}

impl Wake for Nosy {
    fn wake(self: Arc<Self>) {
        Self::look();
    }
}

impl Drop for Nosy {
    fn drop(&mut self) {
        Self::look();
    }
}

#[test]
fn the_code_of_a_task_may_use_the_timers() -> Test {
    let ring = Rc::new(Scheduler::new(8)?);
    RING.set(Some(ring.clone()));
    let mut sleeps: Vec<_> = (0..4).map(|time| Box::pin(sleep(&**ring, ms(60 + time)))).collect();
    let nosy = |sleep: &mut Pin<Box<Sleep<Handle>>>| pin!(sleep).poll(&mut Context::from_waker(&Waker::from(Arc::new(Nosy)))).is_pending();
    for sleep in &mut sleeps {
        // The second waker takes the place of the first.
        assert!(nosy(sleep) && nosy(sleep));
    }
    assert!(LOOKS.replace(0) > 0);
    // Dropped with the timer, and woken.
    sleeps.pop();
    assert!(LOOKS.replace(0) > 0);
    std::thread::sleep(ms(66));
    ring.park_timeout(ms(50))?;
    assert!(LOOKS.replace(0) > 0);
    assert!(sleeps.iter_mut().all(|sleep| poll_once(sleep).is_ready()));
    // Registered for a time that is over: let go at once.
    let past = Instant::now();
    ring.park_timeout(ms(2))?;
    let _ = nosy(&mut Box::pin(sleep_until(&**ring, past)));
    RING.set(None);
    Ok(())
}

#[test]
fn a_timer_that_fires_while_the_next_waker_is_made_is_over() -> Test {
    let ring = Rc::new(Scheduler::new(8)?);
    RING.set(Some(ring.clone()));
    let mut sleep = Box::pin(sleep(&**ring, ms(3)));
    assert!(poll_once(&mut sleep).is_pending());
    let waker = on_clone(|| {
        std::thread::sleep(ms(6));
        let parked = RING.with_borrow(Clone::clone).map(|ring| ring.park_timeout(ms(6)));
        assert!(matches!(parked, Some(Ok(()))), "{parked:?}");
    });
    // The first waker was woken meanwhile, and the new one will not be.
    assert!(pin!(&mut sleep).poll(&mut Context::from_waker(&waker)).is_ready());
    RING.set(None);
    Ok(())
}

#[test]
fn a_busy_thread_finds_at_most_one_completion_of_the_timer() -> Test {
    for task_run in [TaskRun::Deferred, TaskRun::Cooperative, TaskRun::Immediate] {
        let settings = GkRingBuilder::new().entries(8).completions(16).task_run(task_run);
        let ring = Scheduler::build(&settings, Rounds::default())?;
        let (reader, mut writer) = pipe()?;
        let log = Log::new(());
        let readable = opcode::PollAdd::new(Fd(reader.as_raw_fd()), libc::POLLIN as u32).multi(true).build();
        // SAFETY: it points to nothing, and the pipe is open until the ring is gone.
        unsafe { ring.start_entries([readable], Ends::Each, log.clone()) }?;
        let mut sleep = Box::pin(sleep(&*ring, ms(4)));
        assert!(poll_once(&mut sleep).is_pending());
        // The time that the kernel is told is what goes off again and again.
        ring.park_timeout(Duration::from_micros(200))?;
        let start = Instant::now();
        while start.elapsed() < ms(100) {
            // `Cooperative` rings take completions at a system call.
            std::thread::yield_now();
        }
        std::io::Write::write_all(&mut writer, b"x")?;
        ring.submit()?;
        assert!(poll_once(&mut sleep).is_ready());
        assert!(ring.extension().completions.get() <= 2, "{task_run:?}: {} completions", ring.extension().completions.get());
        assert_eq!(log.seen(), [(0, 1, false)], "{task_run:?}: the multishot operation goes on");
        drop(ring);
    }
    Ok(())
}

#[test]
fn the_timer_of_the_kernel_is_not_set_for_a_moment() -> Test {
    // To limit the sleep is cheaper. The ticks are long, so that each time is a moment.
    let settings = GkRingBuilder::new().timer_tick(ms(40));
    let ring = Scheduler::build(&settings, Rounds::default())?;
    let mut sleep = Box::pin(sleep(&*ring, ms(1)));
    assert!(poll_once(&mut sleep).is_pending());
    ring.park_timeout(Duration::from_micros(100))?;
    std::thread::sleep(ms(50));
    ring.submit()?;
    assert_eq!(ring.extension().completions.get(), 0);
    assert!(poll_once(&mut sleep).is_ready());
    Ok(())
}

struct Panics;

impl Wake for Panics {
    fn wake(self: Arc<Self>) {
        std::panic::resume_unwind(Box::new(()));
    }
}

#[test]
fn a_panic_in_a_waker_goes_on_once_the_others_are_woken() -> Test {
    let ring = Scheduler::new(8)?;
    let flag = Arc::new(Flag::default());
    let wakers = [Waker::from(Arc::new(Panics)), Waker::from(flag.clone())];
    let mut sleeps = [ms(2), ms(2)].map(|time| Box::pin(sleep(&*ring, time)));
    for (sleep, waker) in sleeps.iter_mut().zip(&wakers) {
        assert!(pin!(sleep).poll(&mut Context::from_waker(waker)).is_pending());
    }
    std::thread::sleep(ms(4));
    assert!(catch_unwind(AssertUnwindSafe(|| ring.park())).is_err());
    assert!(flag.0.load(std::sync::atomic::Ordering::SeqCst), "the other one was not woken");
    // And the ring keeps time as before.
    let start = Instant::now();
    block_on(&ring, sleep(&*ring, ms(5)))?;
    assert!((ms(5)..ms(500)).contains(&start.elapsed()), "{:?}", start.elapsed());
    Ok(())
}

#[test]
fn of_several_panics_the_first_goes_on_as_it_was() -> Test {
    let ring = Scheduler::new(8)?;
    let mut sleeps = [ms(2), ms(2)].map(|time| Box::pin(sleep(&*ring, time)));
    let panics = Waker::from(Arc::new(Panics));
    for sleep in &mut sleeps {
        assert!(sleep.as_mut().poll(&mut Context::from_waker(&panics)).is_pending());
    }
    std::thread::sleep(ms(4));
    let Err(panic) = catch_unwind(AssertUnwindSafe(|| ring.park())) else { panic!("both are due") };
    assert!(panic.is::<()>(), "not what the waker panicked with");
    Ok(())
}

#[test]
fn a_reset_to_a_time_that_has_passed_wakes_within_the_call() -> Test {
    // Taken before the wheel was made: it is past it, however long ago it was driven.
    let start = Instant::now();
    let ring = Scheduler::new(8)?;
    let flag = Arc::new(Flag::default());
    let mut sleep = Box::pin(sleep(&*ring, ms(3_600_000)));
    assert!(sleep.as_mut().poll(&mut Context::from_waker(&Waker::from(flag.clone()))).is_pending());
    sleep.as_mut().reset(start);
    assert!(flag.0.load(std::sync::atomic::Ordering::SeqCst), "whoever resets has to expect it");
    assert!(poll_once(&mut sleep).is_ready());
    Ok(())
}

#[test]
fn a_timer_that_goes_off_before_the_sleep_ends_it() -> Test {
    // The sleep asks for more than the one completion that the kernel's timer is, and that was there before it began.
    let ring = Scheduler::build(&GkRingBuilder::new().wait(Wait { completions: 5, at_most: Duration::ZERO }), ())?;
    let (start, mut sleep) = (Instant::now(), Box::pin(sleep(&*ring, ms(200))));
    assert!(poll_once(&mut sleep).is_pending());
    ring.park_timeout(ms(1))?;
    std::thread::sleep(ms(210));
    ring.park_timeout(ms(1000))?;
    assert!(poll_once(&mut sleep).is_ready() && start.elapsed() < ms(350), "{:?}", start.elapsed());
    Ok(())
}

thread_local! {
    static HANDLE: RefCell<Option<Handle>> = const { RefCell::new(None) };
    static ENDED: Cell<usize> = const { Cell::new(0) };
}

/// A task that runs at once when it is woken, and starts something on the ring.
struct Starts;

impl Wake for Starts {
    fn wake(self: Arc<Self>) {
        if let Some(ring) = HANDLE.with_borrow(Clone::clone)
            && poll_once(&mut ring.start(Nop)).is_ready()
        {
            ENDED.set(ENDED.get() + 1);
        }
    }
}

#[test]
fn a_panic_as_the_ring_goes_leaves_no_task_waiting() -> Test {
    /// Panics in the shutdown, if it is to.
    struct Ends(bool);
    impl Extension for Ends {
        fn shutdown(&self, _ring: &Handle) {
            if self.0 {
                std::panic::resume_unwind(Box::new("the hook"));
            }
        }
    }
    for hook in [false, true] {
        let ring = Scheduler::build(&GkRingBuilder::new().completions(2).entries(1).timer_slot(false), Ends(hook))?;
        let handle = (*ring).clone();
        let _full = [ring.start(Hour::new()), ring.start(Hour::new())];
        let (first, second) = (Arc::new(Flag::default()), Arc::new(Flag::default()));
        let wakers = [Waker::from(first.clone()), Waker::from(Arc::new(Panics)), Waker::from(second.clone())];
        // Those that wait for a time, and those that wait for a slot.
        HANDLE.set(Some(handle.clone()));
        let mut last = Box::pin(sleep(&handle, ms(3_600_000)));
        assert!(pin!(&mut last).poll(&mut Context::from_waker(&Waker::from(Arc::new(Starts)))).is_pending());
        let mut sleeps = [(); 3].map(|()| Box::pin(sleep(&handle, ms(3_600_000))));
        let mut line = [(); 3].map(|()| ring.start(Nop));
        for ((sleep, nop), waker) in sleeps.iter_mut().zip(&mut line).zip(&wakers) {
            let context = &mut Context::from_waker(waker);
            assert!(pin!(sleep).poll(context).is_pending() && pin!(nop).poll(context).is_pending());
        }
        let Err(panic) = catch_unwind(AssertUnwindSafe(|| drop(ring))) else { panic!("it is handed on") };
        assert_eq!(panic.is::<&str>(), hook, "the first of them");
        HANDLE.set(None);
        assert_eq!(ENDED.take(), 1, "the ring is closed before they are woken");
        for flag in [first, second] {
            assert!(flag.0.load(std::sync::atomic::Ordering::SeqCst));
            assert_eq!(Arc::strong_count(&flag), 2, "only `wakers` is left");
        }
        for sleep in &mut sleeps {
            let Poll::Ready(result) = poll_once(sleep) else { panic!("nobody would wake it") };
            assert_eq!(kind(result), Some(ErrorKind::NotConnected));
        }
        assert!(line.iter_mut().all(|nop| poll_once(nop).is_ready()));
    }
    Ok(())
}

#[test]
fn the_timers_of_a_closed_ring_keep_no_task() -> Test {
    let ring = Scheduler::new(8)?;
    let (flag, mut sleep) = (Arc::new(Flag::default()), Box::pin(sleep(&*ring, ms(3_600_000))));
    let waker = Waker::from(flag.clone());
    assert!(pin!(&mut sleep).poll(&mut Context::from_waker(&waker)).is_pending());
    drop(ring);
    // The task looks what is, and keeps its timer.
    for _ in 0..2 {
        let Poll::Ready(result) = pin!(&mut sleep).poll(&mut Context::from_waker(&waker)) else { panic!("nobody would wake it") };
        assert_eq!(kind(result), Some(ErrorKind::NotConnected));
    }
    drop(waker);
    assert_eq!(Arc::strong_count(&flag), 1);
    Ok(())
}
