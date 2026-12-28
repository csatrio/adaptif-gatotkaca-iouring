# AGENTS.md: `gk-ring-scheduler`

Scope: `crates/gk-ring-scheduler/`. The root `AGENTS.md` applies as well; this file adds what is particular to this crate.
Decisions: `docs/QA.md` Q19, Q21, Q25, Q26 and Q31.

## What the crate is
All that decides about time and order for a ring of `gk-ring-core`: when to enter the kernel, whether to try again, how to make
room in a full queue, how long to sleep, the queue of what completions leave to do, and how long a shutdown waits. `src/lib.rs` is the `Scheduler`; `src/line.rs` the operations that wait for a slot of the ring; `src/extension.rs` is `Extension`,
code at fixed points of it. It is no executor: it wakes tasks and never polls one.

## Dependencies
`gk-ring-contracts` and `gk-ring-core`, without its features. `gk-ring-core` never depends on this crate.

## Invariants
- Work is taken out of the queue before it runs, and the queue is not borrowed meanwhile: the work may use the ring, and a panic
  in one piece leaves the others for the next call.
- Every retry is in `submit_all` and `Pending::make_room`, and each ends: the first when reaping brings nothing, the second after
  `full_queue_submits` tries.
- Work is done in the order it came, and one call does only what was there when it began.
- Who waits for a slot is woken when one is free, at the start of `park` and after each round of work. A woken one leaves the line, so
  one that never comes holds nobody up.
- `park` does not sleep while there is work, nor when it woke one that waits. Every hook that can start something is called before that is looked at.
- The fields of `Scheduler` are dropped in order: the ring closes before the extension goes, also after a panic. Memory
  registered with the kernel can so live in the extension.
- An extension left at its defaults costs nothing: it is a type parameter, called statically.

## Rules
- It uses only the public interface of the core. If something is missing, the core gets a method that does one step, not
  a decision.
- No `unsafe` in `src/`: nothing here needs it.
- A change to `submit`, `park` or `deliver` is on the path of every operation: measure it before and after
  (`docs/ARCHITECTURE.md`, "Speed").

## Tests
`tests/driving.rs`: submit, park, shutdown (rows P4 to P7, P13, P15 to P17). `tests/extension.rs`: what an extension can do.
`tests/line.rs`: more operations than slots. `tests/settings.rs`: each setting of `GkRingBuilder` changes what it says. In `src/lib.rs`: the retries, against a scripted ring.
