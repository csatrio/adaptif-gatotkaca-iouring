# AGENTS.md: `gatotkaca-iouring-timers`

Scope: `crates/gatotkaca-iouring-timers/`. The root `AGENTS.md` applies as well; this file adds what is particular to this crate.
Decisions: `docs/QA.md` Q46, Q47 and Q62.

## What the crate is
Waiting for a time, on the timers of `adaptif-gatotkaca-timers`. `src/lib.rs`: `sleep` and `timeout`, for any `Timers` of that crate, which is
re-exported. `src/global.rs`: `GlobalTimer`, its shared wheel with a thread of its own. `src/poller.rs`: where that thread waits. The timers of a ring
are not here but in `gatotkaca-iouring-scheduler/src/timers.rs`, and `gatotkaca-iouring-core/src/ring/timer.rs`.

## Dependencies
`adaptif-gatotkaca-timers`, `gatotkaca-iouring-contracts` and `libc`. The core and the scheduler are only for the tests.

## Invariants
- Who waits chooses the timers, as the first argument. There is no default and no global instance (`docs/QA.md` Q9).
- No lock of ours: the wheel has the one there is (Q62, the user's rule).
- The wheel keeps the waker of one driver, the thread's. So `GlobalTimer` is no `TimerDrive`, and nothing else calls `poll_timers` on it.
- A `Sleep`, a `Timeout` and a `GlobalTimerFuture` are pinned: none has a `Drop` or an `Unpin` of its own that would move the timer in it.
- A panic in a waker does not end the thread.
- The thread holds the wheel and the `Signal`, never the `Owner`: so it ends when the last handle is gone. A timer is a handle.
- The kernel ends a long wait of `epoll` up to a thousandth late, so the thread waits for most of it and then for the rest (`first_step`).
- This is the one thread that does not sleep on a ring (Q38): it has none, and what ends its sleep is `Poller::notify`.

## Tests
`tests/pinned.rs` drives a wheel with a time of its own, and runs under miri. `tests/timers.rs` runs the same steps on both kinds, and threads that share a global one at random: longer with `TIMER_ROUNDS=60000 cargo test
--release -p gatotkaca-iouring-timers --test timers many_threads` (about 30 s).
