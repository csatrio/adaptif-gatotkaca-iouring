//! Both kinds of timers do the same, and the global one does it for several rings.
#![cfg(not(miri))] // Neither the ring nor the thread of the timers makes calls that miri knows.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    future::{pending, poll_fn, ready},
    io::ErrorKind,
    pin::{Pin, pin},
    sync::{
        Arc, Barrier,
        atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
        mpsc,
    },
    task::{Context, Poll, Wake, Waker},
    thread,
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_core::{advanced::InboxAddress, ring::Handle};
use gatotkaca_iouring_scheduler::timers::{Deadline, GlobalTimer, Sleep, Timers, sleep, sleep_until, timeout, timeout_at};
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler};

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

/// Wakes a task of a ring from any thread: a message ends the sleep of the ring.
struct Remote {
    woken: AtomicBool,
    ring: InboxAddress,
}

impl Wake for Remote {
    fn wake(self: Arc<Self>) {
        // One message is enough until the task ran.
        if !self.woken.swap(true, SeqCst) {
            let sent = self.ring.post(0);
            assert!(sent.is_ok(), "{sent:?}");
        }
    }
}

/// Run `future` on `ring`, which sleeps without a limit of time.
fn run<F: Future>(ring: &Scheduler, future: F) -> Test<F::Output> {
    let inbox = ring.open_inbox(Log::new(()))?;
    let remote = Arc::new(Remote { woken: AtomicBool::new(true), ring: InboxAddress::new(ring, inbox)? });
    let (waker, mut future) = (Waker::from(remote.clone()), pin!(future));
    loop {
        if remote.woken.swap(false, SeqCst) {
            if let Poll::Ready(output) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
                ring.close_inbox(inbox);
                return Ok(output);
            }
        } else {
            ring.park()?;
        }
    }
}

/// What holds for both.
async fn both<T: Timers + Clone + Unpin>(timers: &T) -> Test {
    // The time, and not less.
    for time in [0, 1, 7, 70] {
        let start = Instant::now();
        sleep(timers, ms(time)).await?;
        assert!(start.elapsed() >= ms(time) && start.elapsed() < ms(time + 500), "{time}: {:?}", start.elapsed());
    }
    sleep_until(timers, Instant::now() - ms(5)).await?;
    // The first of two, registered last.
    let (mut long, mut short) = (Box::pin(sleep(timers, ms(3_600_000))), Box::pin(sleep(timers, ms(5))));
    poll_fn(|cx| {
        assert!(Pin::new(&mut long).poll(cx).is_pending());
        Pin::new(&mut short).poll(cx)
    })
    .await?;
    // Ended, it stays so until it is set again.
    (&mut short).await?;
    // By now whoever drives them sleeps until the long one.
    thread::sleep(ms(10));
    let start = Instant::now();
    long.as_mut().reset(start + ms(5));
    assert_eq!(long.deadline(), Deadline::At(start + ms(5)));
    long.await?;
    short.as_mut().reset(start + ms(12));
    short.await?;
    assert!(start.elapsed() >= ms(12));

    // A limit: what is done counts, also with no time at all.
    assert_eq!(timeout(timers, Duration::ZERO, ready(3)).await?, 3);
    assert_eq!(timeout(timers, Duration::MAX, ready(4)).await?, 4);
    let start = Instant::now();
    assert_eq!(kind(timeout(timers, ms(10), pending::<()>()).await), Some(ErrorKind::TimedOut));
    assert!(start.elapsed() >= ms(10));
    let inner = timeout(timers, ms(5), pending::<()>());
    assert_eq!(kind(timeout_at(timers, Deadline::Never, inner).await?), Some(ErrorKind::TimedOut));
    Ok(())
}

#[test]
fn a_ring_keeps_time() -> Test {
    let ring = Scheduler::new(8)?;
    run(&ring, both::<Handle>(&ring))?
}

#[test]
fn a_thread_keeps_time_for_a_ring() -> Test {
    let (ring, global) = (Scheduler::new(8)?, GlobalTimer::new()?);
    run(&ring, both(&global))?
}

#[test]
fn a_deadline_holds_for_the_rings_of_several_threads() -> Test {
    const THREADS: usize = 4;
    let global = GlobalTimer::new()?;
    let (start, ended, ready) = (Instant::now(), Arc::new(AtomicUsize::new(0)), Arc::new(Barrier::new(THREADS)));
    let end = Deadline::At(start + ms(60));
    let threads: Vec<_> = (0..THREADS)
        .map(|_| {
            let (global, ended, ready) = (global.clone(), ended.clone(), ready.clone());
            thread::spawn(move || {
                let ring = Scheduler::new(8)?;
                ready.wait();
                // Each has limits of its own on its own ring as well.
                let work = async {
                    loop {
                        sleep::<Handle>(&ring, ms(3)).await?;
                        ended.fetch_add(1, SeqCst);
                    }
                };
                let result: Test<std::io::Result<Test>> = run(&ring, timeout_at(&global, end, work));
                assert_eq!(kind(result?), Some(ErrorKind::TimedOut));
                Test::Ok(start.elapsed())
            })
        })
        .collect();
    for thread in threads {
        let took = join(thread)??;
        assert!((ms(60)..ms(600)).contains(&took), "{took:?}");
    }
    assert!(ended.load(SeqCst) >= THREADS);
    Ok(())
}

struct Panics;

impl Wake for Panics {
    fn wake(self: Arc<Self>) {
        std::panic::resume_unwind(Box::new("planned"));
    }
}

/// Uses the timers from the thread of the timers, also as it is dropped.
struct Nosy(GlobalTimer, mpsc::Sender<()>);

impl Nosy {
    fn look(&self) {
        assert!(poll_once(&mut Box::pin(sleep(&self.0, ms(1)))).is_pending());
        let _ = self.1.send(());
    }
}

impl Wake for Nosy {
    fn wake(self: Arc<Self>) {
        self.look();
    }
}

impl Drop for Nosy {
    fn drop(&mut self) {
        self.look();
    }
}

fn register(sleep: &mut Pin<Box<Sleep<GlobalTimer>>>, waker: impl Wake + Send + Sync + 'static) -> bool {
    Pin::new(sleep).poll(&mut Context::from_waker(&Waker::from(Arc::new(waker)))).is_pending()
}

#[test]
fn wakers_may_panic_and_use_the_timers() -> Test {
    let global = GlobalTimer::new()?;
    let (sender, looks) = mpsc::channel();
    let mut sleeps: Vec<_> = (0..3).map(|_| Box::pin(sleep(&global, ms(5)))).collect();
    assert!(register(&mut sleeps[0], Panics));
    assert!(register(&mut sleeps[1], Nosy(global.clone(), sender.clone())));
    // The second waker takes the place of the first, which is dropped.
    assert!(register(&mut sleeps[2], Nosy(global.clone(), sender.clone())) && register(&mut sleeps[2], Nosy(global.clone(), sender)));
    // One was dropped here. Two are woken and dropped by the thread.
    for _ in 0..5 {
        looks.recv_timeout(ms(5_000))?;
    }
    assert!(sleeps.iter_mut().all(|sleep| poll_once(sleep).is_ready()));
    let ring = Scheduler::new(8)?;
    run(&ring, Box::pin(sleep(&global, ms(2))))??;
    Ok(())
}

#[test]
fn a_timer_that_is_dropped_lets_go_of_its_waker() -> Test {
    let (ring, global) = (Scheduler::new(8)?, GlobalTimer::new()?);
    fn check<T: Timers + Clone + Unpin>(timers: &T) {
        let flag = Arc::new(Flag::default());
        let mut sleep = Box::pin(sleep(timers, ms(60_000)));
        let waker = Waker::from(flag.clone());
        assert!(Pin::new(&mut sleep).poll(&mut Context::from_waker(&waker)).is_pending());
        drop(waker);
        assert_eq!(Arc::strong_count(&flag), 2);
        drop(sleep);
        assert_eq!(Arc::strong_count(&flag), 1);
    }
    check::<Handle>(&ring);
    check(&global);
    Ok(())
}

#[test]
fn a_timer_that_fires_while_the_next_waker_is_made_is_over() -> Test {
    let global = GlobalTimer::new()?;
    let mut sleep = Box::pin(sleep(&global, ms(5)));
    assert!(poll_once(&mut sleep).is_pending());
    // Its first waker is woken meanwhile, and the new one will not be.
    let waker = on_clone(|| thread::sleep(ms(40)));
    assert!(Pin::new(&mut sleep).poll(&mut Context::from_waker(&waker)).is_ready());
    Ok(())
}

#[test]
fn the_thread_ends_with_the_last_handle_and_not_before() -> Test {
    // A process of its own, as other tests have such threads too.
    if std::env::var_os("GK_ALONE").is_none() {
        let this = std::env::current_exe()?;
        let test = "the_thread_ends_with_the_last_handle_and_not_before";
        let ended = std::process::Command::new(this).args(["--exact", test]).env("GK_ALONE", "1").output()?;
        assert!(ended.status.success(), "{}", String::from_utf8_lossy(&ended.stdout));
        return Ok(());
    }
    let count = || -> std::io::Result<usize> {
        let tasks = std::fs::read_dir("/proc/self/task")?;
        let names = tasks.filter_map(|task| std::fs::read_to_string(task.ok()?.path().join("comm")).ok());
        Ok(names.filter(|name| name.trim() == "gk-timer").count())
    };
    let global = GlobalTimer::new()?;
    let waits = Box::pin(sleep(&global.clone(), Duration::MAX));
    drop(global);
    thread::sleep(ms(20));
    assert_eq!(count()?, 1, "a future is a handle too");
    drop(waits);
    let start = Instant::now();
    while count()? > 0 {
        assert!(start.elapsed() < ms(5_000));
        thread::sleep(ms(1));
    }
    Ok(())
}

#[test]
fn a_tick_is_as_long_as_it_was_set() -> Test {
    let ring = Scheduler::new(8)?;
    // The first tick began with the thread, a moment before the time is taken.
    for (tick, at_least) in [(ms(80), ms(60)), (Duration::from_micros(10), ms(1))] {
        let global = GlobalTimer::build(&GkRingBuilder::new().timer_tick(tick))?;
        let start = Instant::now();
        run(&ring, Box::pin(sleep(&global, ms(1))))??;
        assert!(start.elapsed() >= at_least && start.elapsed() < at_least + ms(100), "{tick:?}: {:?}", start.elapsed());
    }
    Ok(())
}

/// Wakes a plain thread.
struct Bell(thread::Thread, AtomicBool);

impl Wake for Bell {
    fn wake(self: Arc<Self>) {
        self.1.store(true, SeqCst);
        self.0.unpark();
    }
}

/// Threads that register, move, wait for and drop timers of one wheel at random, and hand some to each other. None is early and none is lost.
#[test]
fn many_threads_share_the_timers() -> Test {
    const THREADS: u64 = 6;
    // UNWRAP: does not panic. Without the variable, or with something else in it, the usual number.
    let rounds: u64 = std::env::var("TIMER_ROUNDS").ok().and_then(|rounds| rounds.parse().ok()).unwrap_or(400);
    let global = GlobalTimer::build(&GkRingBuilder::new().timer_tick(Duration::from_micros(50)))?;
    let (sender, receiver) = mpsc::channel::<Pin<Box<Sleep<GlobalTimer>>>>();
    let receiver = Arc::new(std::sync::Mutex::new(receiver));
    let threads: Vec<_> = (0..THREADS)
        .map(|number| {
            let (global, sender, receiver) = (global.clone(), sender.clone(), receiver.clone());
            thread::spawn(move || {
                let mut dice = number.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
                let mut roll = move |sides: u64| {
                    dice ^= dice << 13;
                    dice ^= dice >> 7;
                    dice ^= dice << 17;
                    (dice >> 11) % sides
                };
                let mut kept = Vec::new();
                for _ in 0..rounds {
                    let bell = Arc::new(Bell(thread::current(), AtomicBool::new(false)));
                    let waker = Waker::from(bell.clone());
                    let context = &mut Context::from_waker(&waker);
                    let mut timer = match receiver.try_lock().ok().and_then(|other| other.try_recv().ok()) {
                        // Another thread polled it, and maybe it is over.
                        Some(timer) if roll(2) == 0 => timer,
                        _ => Box::pin(sleep(&global, Duration::from_micros(roll(700)))),
                    };
                    let mut ended = Pin::new(&mut timer).poll(context).is_ready();
                    if roll(3) == 0 {
                        timer.as_mut().reset(Deadline::after(Duration::from_micros(roll(700))));
                        // It can have been over: then it has to be polled.
                        ended = Pin::new(&mut timer).poll(context).is_ready();
                    }
                    match roll(6) {
                        0 => drop(timer),
                        1 => kept.push(timer),
                        2 => drop(sender.send(timer)),
                        _ => {
                            let start = Instant::now();
                            while !ended {
                                while !bell.1.swap(false, SeqCst) {
                                    assert!(start.elapsed() < ms(5_000), "nobody woke it");
                                    thread::park_timeout(ms(5_000));
                                }
                                ended = Pin::new(&mut timer).poll(context).is_ready();
                            }
                            assert!(timer.deadline().is_over(), "too early");
                        }
                    }
                }
            })
        })
        .collect();
    threads.into_iter().try_for_each(join)
}
