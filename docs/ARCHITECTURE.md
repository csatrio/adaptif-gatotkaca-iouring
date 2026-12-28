# Architecture

A workspace of library crates for Linux 6.13 or newer:

| Crate | Holds | Depends on |
|---|---|---|
| `crates/gk-ring-core` | the ring, its hooks, and the features `fs` and `net` | `io-uring`, `libc`; its tests also `gk-ring-utils` |
| `crates/gk-ring-bytes` | `Bytes` and `BytesMut` as buffers of the ring | `gk-ring-core`, `bytes` |
| `crates/gk-ring-utils` | `GkRingArc`, a pointer to a value that counts its own owners | nothing |

`gk-ring-utils` stands alone. Every other crate depends on `gk-ring-core`, and `gk-ring-core` on none of them.
One thread owns a ring and drives it; there is no executor and no global state.

The files of `gk-ring-core`:

| File | Holds |
|---|---|
| `src/buf.rs` | `IoBuf`, `IoBufMut`: buffers an operation can own; `Slice`, a part of one. Their parameter `By` lets another crate implement them for `bytes` and the like, as `gk-ring-bytes` does |
| `src/ring/mod.rs` | `Ring` drives (submit, park, deliver, shut down); `Handle` starts operations; `Builder` |
| `src/ring/op.rs` | `Operation`, the trait of every one-entry operation; `Op`, its future |
| `src/ring/hooks.rs` | `Completions`, `Token`, `Ends`; `Extension`, `Wait` |
| `src/ring/slots.rs` | the table of what is in flight and its state machine: no I/O, no foreign code, runs under miri |
| `src/fs.rs` | feature `fs`: open, read, write, fsync, statx |
| `src/net.rs` | feature `net`: recv, send, accept, connect; `Address` |
| `src/ring/fd.rs` | `AsTarget`, `Target`, `with_target!`; `SharedFd` and its close |

## The path of an operation

1. `Handle::start` asks the operation for its entry, takes a slot and queues the entry with the slot in its `user_data`.
2. `Ring::submit` or `Ring::park` enters the kernel, then takes every completion off the queue. Each one changes its slot
   and may leave work: a waker to wake, an owner to call, dropped data to discard. The work is queued.
3. `Ring::deliver` does that work in order, one piece at a time.
4. The woken future takes the result out of the slot, which frees it.

`fs` and `net` are operations like those of any other crate: they use only the public trait.

## The hooks

| Hook | For |
|---|---|
| `Operation` | one entry, one result |
| `Handle::start_entries` with a `Completions` owner | multishot, zero-copy send in two steps, linked chains (also with `CQE_SKIP_SUCCESS`), link timeouts, readiness |
| `Handle::with_submitter`, `AsTarget` | registered buffers and files, buffer rings |
| `Handle::open_inbox` | messages from other rings |
| `Extension`, the type parameter of `Ring` | before entering, before and after sleeping, after reaping, how to wait, how to wake, at shutdown |

`tests/hooks.rs` builds each of these features in small. An extension left at its defaults costs nothing: 158.5 ns per NOP
against 158.0 without one, 99.5 for the bare `io-uring` crate and 156.5 for the source (32 NOPs per submit, median of 9
rounds of 640,000, one pinned core, Linux 7.0, 2026-12-28; the ranges of the first two overlap).

The shared state and the file of a `SharedFd` are in an `Rc`. With an atomic count instead, a later benchmark took, per NOP
and per empty read of `/dev/zero` (which also counts the file), as the median of six alternating runs: `Rc` 166 and 457 ns,
`GkRingArc` 169 and 459, `Arc` 170 and 468 (same core and queue, 9 rounds of 320,000).

## Invariants

- What the kernel may still use is never freed. It lives in the `Op`, then in the slot if the future is dropped, and is
  leaked if the ring closes before the kernel is done.
- No foreign code runs while the state (`Shared::core`) is borrowed: not wakers (clone, wake, drop), owners, operations or
  dropped data. `Handle::with_submitter` is the one exception, and using the ring inside it panics.
- Completions are delivered only by the `Ring`, never by a `Handle`. So nothing nests, and the order is the kernel's.
- An id is never used twice, so a late cancel, an old `Token` or a late message reaches nothing. The id is the slot (24 bits)
  and its generation (32 bits), and travels whole in `user_data`. A slot whose generations are used up is retired. At most
  2^24 operations, owners and inboxes are open at once; after that, starting one is an error.
- The extension is dropped after the ring is closed, so it can own memory registered with the kernel.
