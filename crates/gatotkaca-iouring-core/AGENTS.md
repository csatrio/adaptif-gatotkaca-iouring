# AGENTS.md: `gatotkaca-iouring-core`

Scope: `crates/gatotkaca-iouring-core/`. The root `AGENTS.md` applies as well; this file adds what is particular to this crate.
Decisions: `docs/QA.md` Q2 to Q4, Q7, Q9, Q10, Q18, Q19, Q21 to Q27, Q29 to Q31, Q33 to Q35, Q39, Q46, Q59 and Q62. Behaviours: `docs/PARITY.md`.

## What the crate is
One io_uring ring for one thread, with hooks for operations. It queues entries, enters the kernel when told, takes completions
off, keeps the table of what is in flight, and closes. `fs` and `net` are operations on top, each behind a feature.

## No scheduling here
The user's rule (Q19). This crate does not decide when to enter the kernel, how long to sleep, when or in which order the work
of completions is done, or how long a shutdown waits: that is `gatotkaca-iouring-scheduler`.
- What is to be done later goes to a `WorkQueue`. No `VecDeque` here: `clippy.toml` refuses it. Another container used as a queue
  of things to do breaks the rule just as much.
- A method of `Ring` does one step and returns. No loop that waits, no deadline, no `thread::sleep`.
- Nothing is tried again (Q26): no `loop` and no `while`. An error of the kernel goes to the caller as it is. The one exception is
  `ETIME` of `submit_and_wait`, the answer to the caller's own timeout.
- If the submission queue is full, `Shared::start` and `Shared::cancel` ask `WorkQueue::make_room` once, while the state is free. What does not fit
  then is refused with `EBUSY`.
- A cancel that missed is told to the `WorkQueue` (`cancel_later`), not repeated.
- That a woken operation starts when it is polled again is no retry of the core: the scheduler said when.
- `gatotkaca-iouring-scheduler` is a dev-dependency, to drive the ring in the tests, and never more.

## Dependencies
`gatotkaca-iouring-contracts`, `io-uring`, `libc`, and `adaptif-gatotkaca-timers` for its `Timers`, which only this crate can implement for `Handle` (Q62). Another is
the user's decision (Q8).
Nothing of them is re-exported (Q52): `just check` refuses it. A crate that names a buffer, a setting or an entry depends on `gatotkaca-iouring-contracts` or
`io-uring` itself; `with_target!` names both by their crate.

## Layout
- `src/ring/`: `mod.rs` (index only), `driver.rs` (`Ring`), `handle.rs` (`Handle`), `shared.rs` (`Shared`, `Core` and their `Steps`), `op.rs`, `aside.rs`, `slots.rs`, `uring.rs`, `fd.rs`, `timer.rs` (`RingTimer`; its unit tests run under miri). `src/fs.rs`, `src/net.rs`: the features.
- `src/advanced/`: the hooks for advanced features: `mod.rs` (index only), `entries.rs` (the ready-made entries), `address.rs`, `alarm.rs`, `register.rs`. `build.rs`: which of them exist.
- `src/entry.rs`: helpers for entries of `fs`, `net` and `advanced`: `with_safety`, `send_flags`, `entry_len`.
- A new operation goes in `fs` or `net` if it is basic (Q3, Q4); an advanced feature gets a crate of its own on the hooks.
- A new hook in `advanced` has `#[cfg(kernel = "<version>")]` (Q33), with a version of the list in `build.rs`, a line in the table of its
  module, and a test in `tests/advanced.rs` with the same `cfg`. It is plumbing: an entry or a registration, and no state.
  What the kernel takes only when the ring is made is a setting of `GkRingBuilder`, with its type (Q34).
- `fs`, `net` and `advanced` use only what another crate could: the public trait, never the inside of `ring`.

## Invariants
In `docs/ARCHITECTURE.md`. The ones a change breaks most easily:
- No code of a caller runs while `Shared::core` is borrowed. A waker is cloned, woken and dropped, and an owner dropped, after
  the borrow ends; the answer of a caller's code goes into a `let` before it begins.
- Memory the kernel may still use is leaked rather than freed. `Operation::lost` (Q59) is the one place where an operation that was in flight when the ring
  closed is taken apart: it leaks what its entry points to. One with a buffer of the caller does not have it, and is leaked whole.
- A ring that closes wakes and tells nobody itself: `Slots::close` hands out a piece of work for each task that waited and each owner, and `Ring::close`
  gives it to the `WorkQueue` once the ring is closed (Q58). An owner in flight is told through a reference of its own, and the slot keeps the leaked one.
- `slots.rs` has no I/O, so that miri can run it. It is full of `unsafe`, by decision (Q30): the comment at its top says what that rests
  on. A change to it runs `just miri-full`, and each `unsafe` block is reached by a unit test.
- The table has a fixed size and never moves. Nothing here grows it, and nothing here keeps what does not fit (Q31): the core asks
  `WorkQueue::wait_in_line`, and the `Op` keeps its own entry until it is polled again.
- Between the start of an operation and the note in its `Op` that it started runs no code of a caller or of the scheduler.
- A slot is filled right after its entries are queued (`Core::queue`), with nothing in between that can fail or run other code.
- The bit `UNUSED` in the id of a slot is what keeps late completions out: a slot not in use always has it.
- `Uring` is borrowed only shared, as its `Submitter` refers to it, and takes a registered descriptor back before it closes.
- With `SqPoll` the kernel reads an entry at any time after it is queued: nothing may count on `submit` for that.
- An `Op` keeps its operation in place until the kernel is done: polling never moves it out before, as a waker can panic.
- An entry for an inbox (`Handle::start_for_inbox`) is known to nobody here: the shutdown neither cancels it nor waits, and the memory it needs
  is for the caller to keep. `Alarm` keeps it in the owner of the inbox.
- Two `Option`s are a must (Q25): `Core::uring`, gone once the ring is closed, and what `Slots::get` finds for an old id.

## Tests
- `src/ring/slots.rs`: the state machine, under miri. `tests/` needs a real ring, which miri does not have.
- `tests/ring.rs` (starting, dropping, closing), `hooks.rs` (each advanced feature in small), `advanced.rs` (the hooks of `advanced`), `by_hand.rs` (a ring without the
  scheduler), `fs.rs`, `net.rs`. A test of driving, waiting or shutdown belongs in `gatotkaca-iouring-scheduler`.
- `tests/common/`: a small executor and operations, used by the tests of the other crates too. `held.rs` there is an allocator that counts the bytes of a thread, for the tests
  of memory over time (`tests/memory.rs` of the scheduler and of the streams).
