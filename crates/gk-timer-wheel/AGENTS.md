# AGENTS.md: `gk-timer-wheel`

Scope: `crates/gk-timer-wheel/`. The root `AGENTS.md` applies as well; this file adds what is particular to this crate.
Decision: `docs/QA.md` Q45.

## What the crate is
The timers as data, and nothing that acts: `src/wheel.rs` is the wheel, `src/ticks.rs` turns an `Instant` into the tick it counts in. Who
drives it is `gk-ring-scheduler` (one wheel for each ring) and `gk-ring-timers` (one behind a lock, for all threads).

## Dependencies
None but the standard library (the user's rule). `just check` refuses one.

## Invariants
At the top of `src/wheel.rs`. The ones a change breaks most easily:
- No waker is cloned, woken or dropped here. It is handed out, as the caller has to end a borrow or a lock first.
- A timer that was handed out keeps its entry until it is removed: so a `Key` never names a newer timer.
- A timer is never early. `next` can be, and `advance` then hands out nothing.

## Rules
- No `unsafe`: `src/lib.rs` forbids it.
- It is adapted from `monoio-gatotkaca-zc`, and so from Tokio: `NOTICE` says so.

## Tests
`tests/wheel.rs` compares it with a sorted map, over random times near and far. Longer: `WHEEL_SEEDS=60000 cargo test --release -p
gk-timer-wheel --test wheel` (about 5 s). All of it runs under miri.
