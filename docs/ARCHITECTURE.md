# Architecture

A workspace of library crates for Linux 6.13 or newer:

| Crate | Holds | Depends on |
|---|---|---|
| `crates/gk-ring-contracts` | the interfaces between the crates | nothing |
| `crates/gk-ring-core` | the ring, its hooks, and the features `fs` and `net` | `gk-ring-contracts`, `io-uring`, `libc` |
| `crates/gk-ring-scheduler` | when the ring is driven, and the queue of what completions leave to do | `gk-ring-contracts`, `gk-ring-core` |
| `crates/gk-ring-bytes` | `Bytes` and `BytesMut` as buffers of the ring | `gk-ring-contracts`, `bytes` |
| `crates/gk-ring-utils` | `GkRingArc`, a pointer to a value that counts its own owners | nothing |

The tests of the core use the scheduler to drive the ring; the core itself never does. One thread owns a ring and drives it;
there is no executor and no global state.

| File | Holds |
|---|---|
| `gk-ring-contracts/src/buf.rs` | `IoBuf`, `IoBufMut`: buffers an operation can own; `Slice`, a part of one, and `OutOfRange`, which hands the buffer back when there is no such part. Their parameter `By` lets another crate implement them for `bytes` and the like, as `gk-ring-bytes` does |
| `gk-ring-contracts/src/target.rs` | `AsTarget`, `Target`: how an operation names its file |
| `gk-ring-contracts/src/completion.rs` | `Completion`, `Completions`, `Ends` |
| `gk-ring-contracts/src/work.rs` | `Work`, what a completion leaves to do; `WorkQueue`, where the ring puts it and asks for room; `Steps`, what makes room; `Wait` |
| `gk-ring-contracts/src/errors.rs` | `RingError`: every error the crates make themselves, and the `io::Error` it becomes |
| `gk-ring-contracts/src/builder.rs` | `GkRingBuilder`: every setting with its default; `TaskRun` |
| `gk-ring-core/src/ring/mod.rs` | `Handle` starts operations; `Ring` enters the kernel, reaps and closes when told |
| `gk-ring-core/src/ring/op.rs` | `Operation`, the trait of every one-entry operation; `Op`, its future |
| `gk-ring-core/src/ring/slots.rs` | the table of what is in flight and its state machine: no I/O, no foreign code, runs under miri; `Token` |
| `gk-ring-core/src/ring/fd.rs` | `with_target!`; `SharedFd` and its close |
| `gk-ring-core/src/fs.rs` | feature `fs`: open, read, write, fsync, statx |
| `gk-ring-core/src/net.rs` | feature `net`: recv, send, accept, connect; `Address` |
| `gk-ring-scheduler/src/lib.rs` | `Scheduler`: submit, try again, make room, park, deliver, shut down |
| `gk-ring-scheduler/src/extension.rs` | `Extension`: code at fixed points of the scheduler |

## The path of an operation

1. `Handle::start` asks the operation for its entry, finds a free slot, queues the entry with the id of that slot in its
   `user_data`, and then fills the slot, so nothing has to be taken back if the entry does not fit. If the queue is full, the
   core first asks `WorkQueue::make_room`, once; the scheduler submits and reaps, and the core queues the entry or refuses it.
2. `Scheduler::submit` or `Scheduler::park` decides whether to enter the kernel and how long to sleep, and tells the `Ring`.
3. `Ring::reap` takes every completion off the queue. Each one changes its slot and may leave `Work`: a waker to wake, an owner
   to call, dropped data to discard. It goes to the `WorkQueue`.
4. `Scheduler::deliver` does that work in order, one piece at a time.
5. The woken future takes the result out of the slot, which frees it.

`fs` and `net` are operations like those of any other crate: they use only the public trait.

## The table of what is in flight

`Slots` is a `Vec` of slots of 48 bytes. A slot has its id, a state, and beside the state what lasts through several of them: the
result and flags, whether there is a result yet, and what a cancel needs to know.

| State | Means | Next |
|---|---|---|
| `Free` | not in use; names the next free slot | `Started`, `Owned`, `Inbox` |
| `Started` | an operation in flight whose future was not polled yet | `Waiting`, `Done`, `Dropped` |
| `Waiting` | the same, with the waker of its task | `Done`, `Dropped` |
| `Done` | the last completion came; the future has not looked yet | `Free` |
| `Dropped` | in flight, but the future is gone; holds its data | `Free` |
| `Owned` | entries of `start_entries`, with their owner | `Free` |
| `Inbox` | an address for messages, with its owner | `Free` |

- One comparison finds a slot: its id against that of the completion or token. A slot not in use has a bit in its id that is
  masked out of every `user_data`, so nothing names it.
- The free slots are a list through the table, the one used last first. The table grows only when the list is empty, and only then
  is the limit looked at.

## The hooks

| Hook | For |
|---|---|
| `Operation` | one entry, one result |
| `Handle::start_entries` with a `Completions` owner | multishot, zero-copy send in two steps, linked chains (also with `CQE_SKIP_SUCCESS`), link timeouts, readiness |
| `Handle::with_submitter`, `AsTarget` | registered buffers and files, buffer rings |
| `Handle::open_inbox` | messages from other rings |
| `WorkQueue` and the methods of `Ring` | a scheduler |
| `Extension`, the type parameter of `Scheduler` | before entering, before and after sleeping, after reaping, how to wait, how to wake, at shutdown |

`gk-ring-core/tests/hooks.rs` and `gk-ring-scheduler/tests/extension.rs` build each of these features in small, and
`gk-ring-core/tests/by_hand.rs` drives a ring without the scheduler.

## Settings

`GkRingBuilder` holds every value that is a choice (QA.md Q21); its fields document them. `Ring::build` reads the sizes,
`task_run`, `submit_all` and `max_in_flight`, and keeps the whole for `Handle::settings`. There
`fs` and `net` find the safety flags (Q22), and the `Scheduler` its `full_queue_submits`, `wait` and `shutdown_*` times. An `Extension` is
given the configured `wait` and may answer another.

## Speed

All on one pinned core, 32 operations per submit, Linux 7.0, 2026-12-28; each number is the median of its rounds.

- An extension left at its defaults costs nothing: 158.5 ns per NOP against 158.0 without one, 99.5 for the bare `io-uring`
  crate and 156.5 for the source (9 rounds of 640,000; the ranges of the first two overlap).
- The shared state and the file of a `SharedFd` are in an `Rc`. With an atomic count instead, a NOP and an empty read of
  `/dev/zero` (which also counts the file) took: `Rc` 166 and 457 ns, `GkRingArc` 169 and 459, `Arc` 170 and 468 (six
  alternating runs of 9 rounds of 320,000).
- The scheduler as a crate of its own, behind `WorkQueue`: a NOP that leaves a waker took 151 ns against 149 before, an empty
  read the same (439 against 445, the ranges overlap; six alternating runs).
- The settings, read from the ring instead of compiled in, and the limit in flight: the same NOP took 148 ns against 146 (six
  alternating runs of 9 rounds of 320,000).
- States instead of `Option`s in `Op` and the slot table (QA.md Q25): the NOP took 148 ns against 151 with `submit` and 150.5 against
  152.5 with `park` (medians of six alternating runs of 9 rounds of 320,000), and an `Op` is 8 bytes smaller.
- Retries in the scheduler, asked for through a trait (QA.md Q26), together with a ring without the index array: no change that
  shows, 148.5 against 149.4 ns with `submit` and 150.5 against 152.3 with `park` (medians of six alternating runs of 9 rounds of
  320,000; the ranges overlap). On the bare `io-uring` crate the array costs about 4 ns of 97 in groups of 32, and nothing one
  at a time.
- The table as described above, against one that moved a whole state at every step, checked an id in three steps and kept the free
  slots in a second `Vec`: a NOP took 129 ns against 147, and 438 instructions outside the kernel against 674 (`perf stat`). With
  1000 in flight at once 126 against 142, one at a time 376 against 386; entries with an owner 122 against 125, where the ranges
  overlap. The bare `io-uring` crate takes 92 (medians of five alternating runs of 9 rounds of 320,000). A cache line of its own
  for each slot (64 bytes) made no difference.
- Errors as constants (QA.md Q29): to refuse an operation because the ring is closed took 8 ns against 48, because too much is in
  flight 10 against 49; the instructions went from 651 to 99 and from 688 to 142. A full queue took 15 against 11, as the way to
  ask for room is out of line now. What succeeds is the same: a NOP 129 ns against 130, an owner 122 against 120, within noise
  (medians of three alternating runs of 9 rounds of 320,000).

## Invariants

- What the kernel may still use is never freed. It lives in the `Op`, then in the slot if the future is dropped, and is
  leaked if the ring closes before the kernel is done.
- The core decides nothing about time or order (QA.md Q19), and does each step once (Q26).
- No foreign code runs while the state (`Shared::core`) is borrowed: not wakers (clone, wake, drop), owners, operations or
  dropped data. Two exceptions: `Handle::with_submitter`, and `WorkQueue::push`, which only keeps the work. Using the ring
  inside either panics.
- The work of completions is done only by the scheduler, never by a `Handle`. So nothing nests, and the order is the kernel's.
- An id is never used twice, so a late cancel, an old `Token` or a late message reaches nothing. The id is the slot (24 bits)
  and its generation (32 bits), and travels whole in `user_data`. A slot whose generations are used up is retired. At most
  2^24 operations, owners and inboxes are open at once, or `max_in_flight`; after that, starting one is an error. The limit
  counts what is open: a retired slot does not use it up.
- The extension is dropped after the ring is closed, so it can own memory registered with the kernel.
