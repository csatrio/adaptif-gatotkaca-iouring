# AGENTS.md: `gk-ring-timers`

Scope: `crates/gk-ring-timers/`. The root `AGENTS.md` applies as well; this file adds what is particular to this crate.
Decisions: `docs/QA.md` Q45 to Q47.

## What the crate is
Waiting for a time. `src/lib.rs`: `sleep` and `timeout`, for any `Timers` of `gk-ring-contracts`. `src/global.rs`: `GlobalTimer`, timers with a
thread of their own. `src/poller.rs`: where that thread waits. The timers of a ring are not here but in `gk-ring-scheduler/src/timers.rs`.

## Dependencies
`gk-ring-contracts`, `gk-ring-utils`, `gk-timer-wheel` and `libc`. The core and the scheduler are only for the tests.

## Invariants
- Who waits chooses the timers, as the first argument. There is no default and no global instance (`docs/QA.md` Q9).
- No code of an executor runs while the state is locked: a waker is cloned, woken and dropped outside. After a waker was stored the state is
  looked at again, as the timer can have fired meanwhile.
- `State::looks_at` is when the thread next looks by itself. Who registers something earlier lowers it and notifies; nobody else does.
- A panic in a waker does not end the thread.
- The thread holds `Shared` and never `Owner`: so it ends when the last handle is gone. A future is a handle.
- The kernel ends a long wait of `epoll` up to a thousandth late, so the thread waits for most of it and then for the rest (`first_step`).
- This is the one thread that does not sleep on a ring (Q38): it has none, and what ends its sleep is `Poller::notify`.

## Tests
`tests/timers.rs` runs the same steps on both kinds, and threads that share a global one at random: longer with `TIMER_ROUNDS=60000 cargo test
--release -p gk-ring-timers --test timers many_threads` (about 30 s).
