# AGENTS.md: `gatotkaca-iouring-scheduler`

Scope: `crates/gatotkaca-iouring-scheduler/`. The root `AGENTS.md` applies as well; this file adds what is particular to this crate.
Decisions: `docs/QA.md` Q19, Q21, Q25, Q26, Q31, Q32, Q34, Q36 to Q39, Q46, Q47, Q51, Q62 and Q65.

## What the crate is
All that decides about time and order for a ring of `gatotkaca-iouring-core`: when to enter the kernel, whether to try again, how to make
room in a full queue, how long to sleep, when what completions leave to do is done, and how long a shutdown waits. `src/lib.rs` is the index, with `src/scheduler.rs` the `Scheduler` (`build`, `submit`, `park`, `deliver`, `drain`), `src/pending.rs` `Pending`, what the ring hands on, `src/submit.rs` the retries and `wait_for_room`, and `src/shutdown.rs` `Closing`, `Farewell` and `Drop`; `src/line.rs` the operations that wait for a slot of the ring; `src/idle.rs` the multishot entries that can be stopped for them; `src/cancels.rs` what the kernel is to be asked again to cancel; `src/timers/mod.rs` the public module `timers` (index only), with `src/timers/sleep.rs` (`sleep`, `Sleep`), `src/timers/timeout.rs` (`timeout`, `Timeout`), `src/timers/ring.rs` the timers of the ring, `src/timers/global.rs` the thread of `GlobalTimer` and `src/timers/poller.rs` where it waits; `src/extension.rs` is `Extension`, code at fixed points of it. It is no executor: it wakes tasks and never polls one.

## Dependencies
`gatotkaca-iouring-contracts`, `gatotkaca-iouring-core` without its features, `adaptif-gatotkaca-timers` and `libc` (only for the `Poller` of `GlobalTimer`). `gatotkaca-iouring-core` never depends on this crate.

## Invariants
- A completion is taken off the ring, or work out of the queue, before the work runs, and nothing is borrowed meanwhile: the work may
  use the ring, also drive it, and a panic in one piece leaves the others for the next call.
- What was reaped early (`Pending::work`) is older than what the ring still has, and is done first. The work itself can reap, so
  `deliver` looks at `Pending::early` before each completion. While that flag is false, the queue is empty.
- After a panic the rest of the completions goes to that queue (`Rest`). Left in the ring, `park` could sleep over them, if the
  setting `wait` asks for more than there are.
- Every retry is in `submit_all` and `Pending::make_room`, and each ends: the first when reaping brings nothing, the second after
  `full_queue_submits` tries. With the setting `sq_poll` it is `wait_for_room`, which ends because the
  thread of the kernel takes all that is queued, or the submit fails when there is no thread any more.
- Work is done in the order it came, and one call does only what was there when it began.
- Who waits for a slot is woken when one is free, at the start of `park` and after each round of work. A woken one leaves the line, so
  one that never comes holds nobody up.
- An entry that was asked to stop counts in `Offers` until its owner withdraws it, which it does at its last completion: so no more are stopped than
  slots are missing. The owner is asked while nothing is borrowed.
- `park` does not sleep while there is work, nor when it woke one that waits or asked an entry to stop. Every hook that can start or drop something is called before that is looked at.
- What is in `Cancels` limits every sleep, in `park` and in the shutdown, and is asked for in every path that submits. An id leaves it only once the kernel
  was asked, also after a panic (`Due`). Only one that was missed again and again waits for `cancel_retry`.
- The next timer ends every sleep of `park`: the kernel was told of it (`Told::At`), or the sleep is limited, as it always is with a `Wait` for several completions. Told is what the kernel took, not what is queued: `entered` comes directly behind every enter of `park` and `submit`. `before_sleep` comes behind every
  hook that can register one. Whatever goes wrong with the kernel's timer (refused, ended, changed as it went off) leads to `Told::Nothing` or
  `Told::WentOff`, never to a time that does not hold.
- `Wakeups::next` is never later than the first timer: a timer that is set for before all that the wheel told of sets the flag `Sooner`, and every read
  of `next` looks at it. The wheel keeps the one waker that `Wakeups::new` gave it, so nothing else may call `poll_timers`.
- A panic of a waker of a timer goes on as the task raised it (`go_on`), not as `TimerPanics`.
- The fields of `Scheduler` are dropped in order: the ring closes before the extension goes, also after a panic. Memory
  registered with the kernel can so live in the extension. If the ring closed with something in flight, the extension is leaked
  (`Closing`), also after a panic.
- An extension left at its defaults costs nothing: it is a type parameter, called statically.
- `Extension::publish` comes directly before every enter, in every path. Only `Scheduler` owns the extension; `Pending` has a `Weak`.
- A ring's thread sleeps only on the ring. `yield_now` in `wait_for_room` is no sleep: it waits for a thread of the kernel that is at work. The one thread that waits elsewhere is that of `GlobalTimer` (Q47), which has no ring (Q38).
- A new method of `Extension` is passed on by the tuple and by `Rc`: one that is forgotten there does nothing, without an error.
- After `Extension::settings`, `build` uses only its answer.
- The end of `drop` is `Farewell`: it wakes everybody that waits, each on its own, and comes behind the close of the ring also after a panic. That includes
  the work a ring leaves that closed with something in flight (`Work::Lost`, `Work::Close`, Q58): the queue is emptied after the close, not before.
- Every round ends in `finish_round`, so that `after_reap` comes in any case: an extension takes back there what it noted before a sleep.
- An extension never lengthens a sleep, and `again` alone never enters the kernel: both are checked in `src/scheduler.rs`, not left to it.
- Who waits chooses the timers, as the first argument of `sleep` and `timeout`: there is no default and no global instance (`docs/QA.md` Q9).
- No lock of ours: the wheel of `adaptif-gatotkaca-timers` has the one there is (Q62, the user's rule).
- The wheel keeps the waker of one driver, that of the thread. So `GlobalTimer` is no `TimerDrive`, and nothing else calls `poll_timers` on it.
- A `Sleep`, a `Timeout` and a `GlobalTimerFuture` are pinned: none has a `Drop` or an `Unpin` of its own that would move the timer in it.
- A panic in a waker does not end the thread of `GlobalTimer`.
- That thread holds the wheel and the `Signal`, never the `Owner`: so it ends when the last handle is gone. A timer is a handle.
- The kernel ends a long wait of `epoll` up to a thousandth late, so the thread waits for most of it and then for the rest (`first_step`).

## Rules
- It uses only the public interface of the core. If something is missing, the core gets a method that does one step, not
  a decision.
- `unsafe` in `src/` is only where the timers need it: the pin projection of `Sleep`, `Timeout` and `GlobalTimerFuture`, and the system calls in `timers/poller.rs`; each block says its safety.
- A change to `submit`, `park` or `deliver` is on the path of every operation: measure it before and after
  (`docs/ARCHITECTURE.md`, "Speed").

## Tests
`tests/driving.rs`: submit, park, shutdown (rows P4 to P7, P13, P15 to P17). `tests/extension.rs`: what an extension can do.
`tests/runtime.rs`: the same for what the driver of a runtime needs.
`tests/line.rs`: more operations than slots. `tests/aside.rs`: operations that nobody waits for at the moment. `tests/cancel.rs`: cancels that miss, and memory after a shutdown that gave up.
`tests/memory.rs`: memory over time. Its allocator counts the bytes of the thread of a test, which starts and cancels the same thing many times, at each moment: after
three times as many it holds no more. A new list or a new way to give something up gets a test there. A count that changed is taken again, and only what grew each time is
growth: a cancel that waits to be asked for once more is 32 bytes at one count and none at the next (`docs/GOTCHAS.md`).
`tests/timers.rs`: the timers of a ring, on every kind of ring. `tests/sleep.rs`: both kinds of timers do the same, and `GlobalTimer` serves several rings and threads (`many_threads`: `TIMER_ROUNDS=60000 cargo test --release -p gatotkaca-iouring-scheduler --test sleep many_threads`, about 30 s). `tests/pinned.rs`: `sleep` and `timeout` on a wheel that the test drives, under miri. `tests/given_up.rs`: a timer given up at each moment leaves no memory, thread or descriptor behind; many timers take no more memory than few.
`tests/faults.rs`: what happens when the kernel refuses at one moment (`common/faults.rs` of the core takes the place of `syscall`).
`tests/storm.rs`: random work on random settings, with timers, completions that drive the ring, hooks that panic and a kernel that refuses, checked for lost wakes, leaks and use after free; run it longer after a change to starting,
dropping, cancelling or shutdown: `STORM_SEEDS=40000 cargo test --release -p gatotkaca-iouring-scheduler --test storm`. `tests/timer_storm.rs`: random timers and a kernel that refuses, checked for how late each is: `TIMER_STORM_SEEDS=4000 cargo test --release -p gatotkaca-iouring-scheduler --test timer_storm` (about 2 min). `tests/settings.rs`: each setting of `GkRingBuilder` changes what it says. In `src/tests.rs`: the retries, against a scripted ring.
