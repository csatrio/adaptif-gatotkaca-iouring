//! A `sleep` or a `timeout` that is given up at each moment leaves nothing behind. Who keeps its waker is counted, and what the
//! process holds (memory, threads, descriptors) is compared after few rounds and after many.
#![cfg(not(miri))] // Neither the ring nor the thread of the timers makes calls that miri knows.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    alloc::{GlobalAlloc, Layout, System},
    future::pending,
    io::ErrorKind,
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicIsize, AtomicUsize, Ordering::SeqCst},
    },
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_core::ring::Handle;
use gatotkaca_iouring_scheduler::Scheduler;
use gatotkaca_iouring_scheduler::timers::{Deadline, GlobalTimer, Sleep, Timers, sleep, sleep_until, timeout};

/// The bytes the process holds: what it took less what it gave back.
static HELD: AtomicIsize = AtomicIsize::new(0);

struct Counting;

// SAFETY: the allocator of the system does the work.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        HELD.fetch_add(layout.size() as isize, SeqCst);
        // SAFETY: the caller's layout, handed on.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size() as isize, SeqCst);
        // SAFETY: the caller's pointer and layout, handed on.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// One test at a time: they count what the whole process holds.
static ALONE: Mutex<()> = Mutex::new(());

fn alone() -> MutexGuard<'static, ()> {
    // UNWRAP: does not panic. If a test failed with the lock, the next one runs all the same.
    ALONE.lock().unwrap_or_else(PoisonError::into_inner)
}

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

const HOUR: Duration = Duration::from_secs(3600);

/// Counts how often it is woken.
#[derive(Default)]
struct Woken(AtomicUsize);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, SeqCst);
    }
}

fn task() -> (Arc<Woken>, Waker) {
    let task = Arc::new(Woken::default());
    (task.clone(), Waker::from(task))
}

fn poll<F: Future + Unpin>(future: &mut F, waker: &Waker) -> Poll<F::Output> {
    Pin::new(future).poll(&mut Context::from_waker(waker))
}

/// Let time go by, `pass` each time, until `done`. False if that takes more than five seconds.
fn until(pass: &dyn Fn(Duration) -> Test, done: impl Fn() -> bool) -> Test<bool> {
    let start = Instant::now();
    while !done() {
        if start.elapsed() > ms(5_000) {
            return Ok(false);
        }
        pass(ms(1))?;
    }
    Ok(true)
}

/// Says when it is dropped.
struct Inner(Arc<AtomicUsize>);

impl Drop for Inner {
    fn drop(&mut self) {
        self.0.fetch_add(1, SeqCst);
    }
}

/// Each moment at which a timer can be given up. `pass` lets the time go by, as these timers need it.
fn moments<T: Timers + Clone + Unpin>(timers: &T, pass: &dyn Fn(Duration) -> Test) -> Test {
    // Never polled.
    drop(Box::pin(sleep(timers, HOUR)));
    drop(Box::pin(sleep(timers, Duration::MAX)));
    let mut never_polled = Box::pin(sleep(timers, HOUR));
    never_polled.as_mut().reset(Instant::now() + ms(1));
    never_polled.as_mut().reset(Deadline::Never);
    drop(never_polled);

    // Registered.
    for time in [ms(50), HOUR, Duration::from_secs(86_400 * 365 * 30), Duration::MAX] {
        let ((woken, waker), mut waits) = (task(), Box::pin(sleep(timers, time)));
        assert!(poll(&mut waits, &waker).is_pending());
        drop(waker);
        assert_eq!(Arc::strong_count(&woken), 2);
        drop(waits);
        assert_eq!((Arc::strong_count(&woken), woken.0.load(SeqCst)), (1, 0), "{time:?}");
    }

    // Due, and woken or not, but not polled again.
    let ((woken, waker), mut waits) = (task(), Box::pin(sleep(timers, ms(2))));
    assert!(poll(&mut waits, &waker).is_pending());
    drop(waker);
    thread::sleep(ms(6));
    drop(waits);
    assert!(until(pass, || Arc::strong_count(&woken) == 1)?, "its waker is kept");
    assert!(woken.0.load(SeqCst) <= 1);

    // Over: woken once, and then given up without a look, or with one.
    for look in [false, true] {
        let ((woken, waker), mut waits) = (task(), Box::pin(sleep(timers, ms(2))));
        assert!(poll(&mut waits, &waker).is_pending());
        assert!(until(pass, || woken.0.load(SeqCst) > 0)?, "never woken");
        assert!(until(pass, || Arc::strong_count(&woken) == 2)?, "its waker is kept after it was woken");
        if look {
            assert!(poll(&mut waits, &waker).is_ready());
            assert!(poll(&mut waits, &waker).is_ready(), "it stays over");
            assert_eq!(Arc::strong_count(&woken), 2);
        }
        drop(waits);
        pass(ms(3))?;
        assert_eq!((Arc::strong_count(&woken), woken.0.load(SeqCst)), (2, 1));
    }

    // Another task takes it over: the first waker goes at once and is not woken, the second once.
    let ((first, first_waker), (second, second_waker)) = (task(), task());
    let mut waits = Box::pin(sleep(timers, ms(20)));
    assert!(poll(&mut waits, &first_waker).is_pending());
    assert!(poll(&mut waits, &second_waker).is_pending());
    assert_eq!((Arc::strong_count(&first), Arc::strong_count(&second)), (2, 3));
    assert!(poll(&mut waits, &second_waker).is_pending());
    assert_eq!(Arc::strong_count(&second), 3, "the same task is kept once");
    assert!(until(pass, || second.0.load(SeqCst) > 0)?, "never woken");
    assert!(until(pass, || Arc::strong_count(&second) == 2)?);
    assert_eq!((first.0.load(SeqCst), second.0.load(SeqCst)), (0, 1));
    drop(waits);

    // Moved: to sooner it wakes without being polled; over, it has to be polled; back and forth, and given up there.
    let ((woken, waker), mut waits) = (task(), Box::pin(sleep(timers, HOUR)));
    assert!(poll(&mut waits, &waker).is_pending());
    waits.as_mut().reset(Instant::now() + HOUR * 2);
    waits.as_mut().reset(Deadline::Never);
    waits.as_mut().reset(Instant::now() + ms(3));
    assert_eq!(Arc::strong_count(&woken), 3);
    assert!(until(pass, || woken.0.load(SeqCst) > 0)?, "moved to sooner, and never woken");
    assert!(until(pass, || Arc::strong_count(&woken) == 2)?);
    waits.as_mut().reset(Instant::now() + HOUR);
    assert!(poll(&mut waits, &waker).is_pending());
    assert_eq!(Arc::strong_count(&woken), 3);
    for _ in 0..50 {
        waits.as_mut().reset(Instant::now() + ms(40));
        waits.as_mut().reset(Instant::now() + HOUR);
        waits.as_mut().reset(Deadline::Never);
    }
    // Into the past and away again: due, and woken or not. If it was, it has to be polled anew.
    waits.as_mut().reset(Instant::now() - ms(5));
    waits.as_mut().reset(Instant::now() + HOUR);
    pass(ms(3))?;
    let before = woken.0.load(SeqCst);
    assert!((1..=2).contains(&before));
    assert!(poll(&mut waits, &waker).is_pending());
    assert_eq!(Arc::strong_count(&woken), 3);
    waits.as_mut().reset(Instant::now() - ms(5));
    assert!(until(pass, || woken.0.load(SeqCst) == before + 1)?, "moved into the past, and never woken");
    drop(waits);
    assert!(until(pass, || Arc::strong_count(&woken) == 2)?, "its waker is kept");
    drop(waker);

    // A limit: what it limits is dropped with it, once, whether the time was over or not.
    for over in [false, true] {
        let (dropped, (woken, waker)) = (Arc::new(AtomicUsize::new(0)), task());
        let inner = Inner(dropped.clone());
        let mut limited = Box::pin(timeout(timers, if over { ms(2) } else { HOUR }, async move {
            pending::<()>().await;
            drop(inner);
        }));
        assert!(limited.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
        if over {
            assert!(until(pass, || woken.0.load(SeqCst) > 0)?, "never woken");
            let Poll::Ready(result) = limited.as_mut().poll(&mut Context::from_waker(&waker)) else { panic!("the time is over") };
            assert_eq!(kind(result), Some(ErrorKind::TimedOut));
        }
        assert_eq!(dropped.load(SeqCst), 0, "it is dropped with the limit");
        drop(limited);
        assert_eq!(dropped.load(SeqCst), 1);
        assert!(until(pass, || Arc::strong_count(&woken) == 2)?, "its waker is kept");
    }
    Ok(())
}

#[test]
fn a_timer_of_a_thread_given_up_at_any_moment_leaves_nothing() -> Test {
    let _alone = alone();
    let global = GlobalTimer::new()?;
    let pass = |time| {
        thread::sleep(time);
        Ok(())
    };
    for _ in 0..3 {
        moments(&global, &pass)?;
    }
    // Given up on another thread, and with the last handle.
    let ((woken, waker), mut waits) = (task(), Box::pin(sleep(&global, HOUR)));
    assert!(poll(&mut waits, &waker).is_pending());
    let mut last = Box::pin(sleep(&global, ms(3)));
    assert!(poll(&mut last, &waker).is_pending());
    drop(global);
    join(thread::spawn(move || drop(waits)))?;
    assert_eq!(Arc::strong_count(&woken), 3);
    assert!(until(&pass, || woken.0.load(SeqCst) == 1)?, "the last handle is a future, and it is never woken");
    join(thread::spawn(move || drop(last)))?;
    assert!(until(&pass, || Arc::strong_count(&woken) == 2)?);
    Ok(())
}

#[test]
fn a_timer_of_a_ring_given_up_at_any_moment_leaves_nothing() -> Test {
    let _alone = alone();
    let ring = Scheduler::new(8)?;
    let handle: Handle = (*ring).clone();
    let pass = |time| Ok(ring.park_timeout(time)?);
    for _ in 0..3 {
        moments(&handle, &pass)?;
    }
    // The ring goes while timers wait, are due and are over: each is woken, and gives its waker back when it is polled or dropped.
    let tasks: Vec<_> = (0..4).map(|_| task()).collect();
    let mut sleeps: Vec<Pin<Box<Sleep<Handle>>>> = [HOUR, ms(1), ms(1), Duration::MAX].map(|time| Box::pin(sleep(&handle, time))).into();
    for (waits, (_, waker)) in sleeps.iter_mut().zip(&tasks) {
        assert!(poll(waits, waker).is_pending());
    }
    ring.park_timeout(ms(4))?;
    drop(ring);
    for (woken, _) in &tasks {
        assert_eq!((woken.0.load(SeqCst), Arc::strong_count(woken)), (1, 2));
    }
    let mut ends = Vec::new();
    for ((waits, (woken, waker)), again) in sleeps.iter_mut().zip(&tasks).zip([true, true, false, false]) {
        if again {
            waits.as_mut().reset(Instant::now() + HOUR);
            ends.push(match poll(waits, waker) {
                Poll::Ready(result) => kind(result),
                Poll::Pending => panic!("nobody drives it"),
            });
            waits.as_mut().reset(Instant::now() + HOUR);
        }
        assert_eq!(Arc::strong_count(woken), 2, "a closed ring keeps a waker");
    }
    assert_eq!(ends, [Some(ErrorKind::NotConnected); 2]);
    drop(sleeps);
    assert!(tasks.iter().all(|(woken, _)| Arc::strong_count(woken) == 2));
    Ok(())
}

/// How many threads of timers there are, and how many descriptors are open.
fn threads_and_files() -> Test<(usize, usize)> {
    let names = std::fs::read_dir("/proc/self/task")?.filter_map(|task| std::fs::read_to_string(task.ok()?.path().join("comm")).ok());
    Ok((names.filter(|name| name.trim() == "gk-timer").count(), std::fs::read_dir("/proc/self/fd")?.count()))
}

/// Timers come and go on `timers`, `rounds` times, in every way.
fn rounds_of<T: Timers + Clone + Unpin>(timers: &T, rounds: usize, waker: &Waker) {
    let far = [ms(70), HOUR, HOUR * 24 * 20, HOUR * 24 * 365 * 3, Duration::MAX];
    for round in 0..rounds {
        let mut waits = Box::pin(sleep(timers, far[round % far.len()]));
        assert!(poll(&mut waits, waker).is_pending());
        if round % 2 == 0 {
            waits.as_mut().reset(Instant::now() + far[(round / 2) % 4]);
            waits.as_mut().reset(Instant::now() - ms(1));
            waits.as_mut().reset(Instant::now() + HOUR);
        }
        if round % 3 == 0 {
            let limited = timeout(timers, far[round % 4], pending::<()>());
            let mut limited = Box::pin(limited);
            assert!(limited.as_mut().poll(&mut Context::from_waker(waker)).is_pending());
        }
        if round % 5 == 0 {
            assert!(poll(&mut waits, Waker::noop()).is_pending());
        }
        if round % 7 == 0 {
            // Over at once with a thread. A ring that looked at its wheel long ago registers it, and wakes the task in its next round.
            let _ = poll(&mut Box::pin(sleep_until(timers, Instant::now() - ms(1))), waker);
        }
    }
}

/// Sixteen at once become due, `rounds` times: each is over and polled, over and not polled, or given up as it is due.
fn rounds_of_due<T: Timers + Clone + Unpin>(timers: &T, rounds: usize, pass: &dyn Fn(Duration) -> Test) -> Test {
    for _ in 0..rounds {
        let (woken, waker) = task();
        let mut sleeps: Vec<_> = (0..16).map(|at| Box::pin(sleep(timers, ms(1 + at % 2)))).collect();
        assert!(sleeps.iter_mut().all(|waits| poll(waits, &waker).is_pending()));
        sleeps.truncate(12);
        assert!(until(pass, || woken.0.load(SeqCst) >= 12)?, "never woken");
        assert!(sleeps.iter_mut().skip(6).all(|waits| poll(waits, &waker).is_ready()));
    }
    Ok(())
}

/// What may be held more: the list of the thread for those that are due at once grows to the most there ever were, 16 here. One byte for
/// each round would be many times this.
const SLACK: isize = 512;

/// What the process holds more now than when it held `once`.
fn grown(once: isize) -> isize {
    HELD.load(SeqCst) - once
}

#[test]
fn many_timers_of_a_thread_take_no_more_memory_than_few() -> Test {
    let _alone = alone();
    let global = GlobalTimer::new()?;
    let pass = |time| {
        thread::sleep(time);
        Ok(())
    };
    let (woken, waker) = task();
    rounds_of(&global, 20_000, &waker);
    rounds_of_due(&global, 30, &pass)?;
    thread::sleep(ms(20));
    let few = HELD.load(SeqCst);
    rounds_of(&global, 60_000, &waker);
    rounds_of_due(&global, 90, &pass)?;
    thread::sleep(ms(20));
    assert!(grown(few) <= SLACK, "{} bytes more", grown(few));
    assert_eq!(Arc::strong_count(&woken), 2);
    Ok(())
}

#[test]
fn many_timers_of_a_ring_take_no_more_memory_than_few() -> Test {
    let _alone = alone();
    let ring = Scheduler::new(8)?;
    let handle: Handle = (*ring).clone();
    let pass = |time| Ok(ring.park_timeout(time)?);
    let (woken, waker) = task();
    rounds_of(&handle, 20_000, &waker);
    rounds_of_due(&handle, 30, &pass)?;
    let few = HELD.load(SeqCst);
    rounds_of(&handle, 60_000, &waker);
    rounds_of_due(&handle, 90, &pass)?;
    assert!(grown(few) <= SLACK, "{} bytes more", grown(few));
    assert_eq!(Arc::strong_count(&woken), 2);
    Ok(())
}

/// Global timers come and go, with futures that outlive the handle they were made of, on this thread and others.
fn timers_come_and_go(rounds: usize) -> Test {
    for round in 0..rounds {
        let global = GlobalTimer::new()?;
        let (woken, waker) = task();
        let mut sleeps: Vec<_> = [ms(1), HOUR, Duration::MAX, ms(30)].map(|time| Box::pin(sleep(&global, time))).into();
        assert!(sleeps.iter_mut().all(|waits| poll(waits, &waker).is_pending()));
        let clone = global.clone();
        let threads: Vec<_> = match round % 4 {
            // The handle first, the futures on other threads, one each.
            0 => {
                drop((global, clone));
                sleeps.into_iter().map(|waits| thread::spawn(move || drop(waits))).collect()
            }
            // The futures first, then the handles on two threads at once.
            1 => {
                drop(sleeps);
                [global, clone].map(|handle| thread::spawn(move || drop(handle))).into()
            }
            // A future is the last, and is given up as it is due.
            2 => {
                drop((global, clone));
                let last = sleeps.swap_remove(0);
                drop(sleeps);
                vec![thread::spawn(move || {
                    thread::sleep(ms(1));
                    drop(last);
                })]
            }
            // All at once, here.
            _ => {
                drop(sleeps);
                drop((clone, global));
                Vec::new()
            }
        };
        for thread in threads {
            join(thread)?;
        }
        let start = Instant::now();
        while Arc::strong_count(&woken) > 2 {
            assert!(start.elapsed() < ms(5_000), "round {round}: a waker is kept by timers that are gone");
            thread::sleep(ms(1));
        }
    }
    Ok(())
}

#[test]
fn global_timers_that_are_gone_leave_no_thread_no_file_and_no_memory() -> Test {
    let _alone = alone();
    let settled = |wanted: (usize, usize)| -> Test<(usize, usize)> {
        let start = Instant::now();
        while threads_and_files()? != wanted && start.elapsed() < ms(5_000) {
            thread::sleep(ms(1));
        }
        threads_and_files()
    };
    let before = threads_and_files()?;
    assert_eq!(before.0, 0, "the tests of this file run one at a time");
    timers_come_and_go(40)?;
    assert_eq!(settled(before)?, before, "threads and descriptors");
    thread::sleep(ms(20));
    let few = HELD.load(SeqCst);
    timers_come_and_go(120)?;
    assert_eq!(settled(before)?, before, "threads and descriptors");
    thread::sleep(ms(20));
    assert!(grown(few) <= SLACK, "{} bytes more", grown(few));
    Ok(())
}

/// How often the one thread of timers got to run: the third number of its `schedstat`.
fn runs_of_the_thread() -> Test<u64> {
    let mut runs = Vec::new();
    for task in std::fs::read_dir("/proc/self/task")? {
        let path = task?.path();
        if std::fs::read_to_string(path.join("comm")).is_ok_and(|name| name.trim() == "gk-timer") {
            let stat = std::fs::read_to_string(path.join("schedstat"))?;
            runs.push(stat.split_whitespace().nth(2).ok_or_else(|| Failure::missing("the number of runs"))?.parse()?);
        }
    }
    match runs[..] {
        [one] => Ok(one),
        _ => Err(Failure::missing("the one thread of timers")),
    }
}

#[test]
fn the_thread_sleeps_while_nothing_is_due() -> Test {
    let _alone = alone();
    let start = Instant::now();
    while threads_and_files()?.0 > 0 {
        assert!(start.elapsed() < ms(5_000), "a thread of timers that are gone");
        thread::sleep(ms(1));
    }
    let global = GlobalTimer::new()?;
    let (woken, waker) = task();
    // Far ones in every wheel, one for never, one that was moved away from the next moment, and one that is over and not looked at.
    let mut sleeps: Vec<_> =
        [ms(400), HOUR, HOUR * 24 * 30, HOUR * 24 * 365 * 5, Duration::MAX, ms(3), ms(2)].map(|time| Box::pin(sleep(&global, time))).into();
    assert!(sleeps.iter_mut().all(|waits| poll(waits, &waker).is_pending()));
    sleeps[5].as_mut().reset(Instant::now() + HOUR);
    thread::sleep(ms(30));
    assert_eq!(woken.0.load(SeqCst), 1);
    let before = runs_of_the_thread()?;
    thread::sleep(ms(300));
    let runs = runs_of_the_thread()? - before;
    assert!(runs <= 6, "it woke {runs} times in 300 ms for nothing");
    Ok(())
}
