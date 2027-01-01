//! Random timers on random rings, whose kernel refuses at times: none is early, and none is late. `storm.rs` sees whether a wake is lost, and
//! this one how long it takes.
//!
//! Longer: `TIMER_STORM_SEEDS=4000 cargo test --release -p gatotkaca-iouring-scheduler --test timer_storm`, and other seeds with `TIMER_STORM_FIRST`.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;
#[path = "../../gatotkaca-iouring-core/tests/common/faults.rs"]
mod faults;

use std::{
    pin::Pin,
    ptr,
    sync::{Arc, atomic::Ordering::SeqCst},
    task::{Context, Waker},
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::{completion::Ends, work::Wait};
use gatotkaca_iouring_core::ring::Handle;
use gatotkaca_iouring_scheduler::timers::{Deadline, Sleep, sleep};
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler, SqPoll, TaskRun};
use io_uring::{opcode, types::CancelBuilder};

/// Later than this is late, besides the tick. A thread that has a core for itself is within 1 ms.
const SLACK: Duration = Duration::from_millis(5);

/// xorshift64.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % sides
    }

    fn pick<T: Copy, const N: usize>(&mut self, from: [T; N]) -> T {
        from[self.roll(N as u64) as usize]
    }

    fn time(&mut self) -> Duration {
        let most = self.pick([300, 3_000, 30_000, 3_600_000_000]);
        micros(self.roll(most))
    }
}

fn micros(micros: u64) -> Duration {
    Duration::from_micros(micros)
}

struct Task {
    sleep: Pin<Box<Sleep<Handle>>>,
    flag: Arc<Flag>,
}

impl Task {
    /// Whether it still waits.
    fn poll(&mut self) -> bool {
        self.flag.0.store(false, SeqCst);
        let waits = Pin::new(&mut self.sleep).poll(&mut Context::from_waker(&Waker::from(self.flag.clone()))).is_pending();
        assert!(waits || self.sleep.deadline().is_over(), "too early");
        waits
    }

    fn is_woken(&self) -> bool {
        self.flag.0.load(SeqCst)
    }

    /// How long it had been over at `now`: nothing if it was not.
    fn over_at(&self, now: Instant) -> Duration {
        match self.sleep.deadline() {
            Deadline::At(end) => now.saturating_duration_since(end),
            Deadline::Never => Duration::ZERO,
        }
    }
}

fn settings(dice: &mut Dice) -> GkRingBuilder {
    let entries = 4 << dice.roll(3);
    let settings = GkRingBuilder::new().entries(entries).completions(entries << dice.roll(3)).submit_all(dice.roll(2) == 0);
    let settings =
        settings.full_queue_submits(dice.pick([0, 1, 8])).timer_slot(dice.roll(4) > 0).timer_tick(micros(dice.pick([1000, 100, 7])));
    let settings = if dice.roll(3) == 0 {
        settings.wait(Wait { completions: 1 + dice.roll(6) as u32, at_most: micros(dice.pick([0, 30_000, 60_000])) })
    } else {
        settings
    };
    match dice.roll(6) {
        0 => settings.sq_poll(SqPoll::On { idle: Duration::from_millis(1) }),
        1 => settings.task_run(TaskRun::Immediate),
        2 => settings.task_run(TaskRun::Cooperative),
        _ => settings,
    }
}

/// Returns how late the latest was.
fn storm(seed: u64) -> Test<Duration> {
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let settings = settings(&mut dice);
    let ring = Scheduler::build(&settings, ())?;
    faults::plant(dice.pick([0, 0, 3, 8]), seed);
    let (mut tasks, mut worst): (Vec<Task>, _) = (Vec::new(), Duration::ZERO);
    for _ in 0..60 {
        let index = dice.roll(tasks.len().max(1) as u64) as usize;
        match dice.roll(14) {
            0..4 => {
                let mut task = Task { sleep: Box::pin(sleep(&*ring, dice.time())), flag: Arc::default() };
                if task.poll() {
                    tasks.push(task);
                }
            }
            4 if index < tasks.len() => {
                tasks[index].sleep.as_mut().reset(Deadline::after(dice.time()));
                if !tasks[index].poll() {
                    tasks.swap_remove(index);
                }
            }
            5 if index < tasks.len() => drop(tasks.swap_remove(index)),
            // A task that is busy.
            6 => std::thread::sleep(micros(dice.roll(5000))),
            7 => faults::refuse(1 + dice.roll(4) as u32, dice.pick([libc::EAGAIN, libc::EBUSY])),
            8 => {
                let entry = match dice.roll(3) {
                    // Refused by the kernel, which can stop there.
                    0 => opcode::Timeout::new(ptr::null()).build(),
                    1 => opcode::Nop::new().build(),
                    // Also the timer of the kernel.
                    _ => opcode::AsyncCancel2::new(CancelBuilder::any().all()).build(),
                };
                for _ in 0..=dice.roll(5) {
                    // A full queue takes no more.
                    // SAFETY: a null pointer is no memory, and is answered with an error. The others have none.
                    let _ = unsafe { ring.start_entries([entry.clone()], Ends::Each, Log::new(())) };
                }
            }
            how @ 9..14 => {
                let limit = if dice.roll(3) == 0 { Duration::ZERO } else { micros(dice.roll(20_000)) };
                let start = Instant::now();
                // It can be refused.
                let _ = if how == 9 { ring.submit() } else { ring.park_timeout(limit) };
                let end = Instant::now();
                for task in &tasks {
                    // Over before the ring was driven: that has to wake it. Over meanwhile: that has to end the sleep.
                    let late = if task.is_woken() { task.over_at(end).min(end - start) } else { task.over_at(start) };
                    worst = worst.max(late.saturating_sub(settings.timer_tick));
                }
                tasks.retain_mut(|task| !task.is_woken() || task.poll());
            }
            _ => {}
        }
    }
    faults::refuse(0, 0);
    faults::plant(0, 0);
    Ok(worst)
}

#[test]
fn no_timer_is_late() -> Test {
    // UNWRAP: does not panic. Without the variable, or with something else in it, the usual number.
    let asked = |name: &str, usual: u64| std::env::var(name).ok().and_then(|number| number.parse().ok()).unwrap_or(usual);
    let first = asked("TIMER_STORM_FIRST", 1);
    for seed in first..first + asked("TIMER_STORM_SEEDS", 60) {
        // A machine that is busy can make one late, but not the same one each time.
        let mut late = Duration::MAX;
        for _ in 0..5 {
            late = late.min(storm(seed)?);
            if late <= SLACK {
                break;
            }
        }
        assert!(
            late <= SLACK,
            "seed {seed}: {late:?} late, each time; {:?}",
            settings(&mut Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1))
        );
    }
    Ok(())
}
