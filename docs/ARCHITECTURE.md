# Architecture

One library crate for Linux 6.13 or newer. It depends on `io-uring` and `libc`. One thread owns a ring and drives it;
there is no executor and no global state.

| File | Holds |
|---|---|
| `src/buf.rs` | `IoBuf`, `IoBufMut`: buffers an operation can own; `Slice`, a part of one |
| `src/ring/mod.rs` | `Ring` drives (submit, park, deliver, shut down); `Handle` starts operations; `Builder` |
| `src/ring/op.rs` | `Operation`, the trait of every one-entry operation; `Op`, its future |
| `src/ring/hooks.rs` | `Completions`, `Token`, `Ends`; `Extension`, `Wait` |
| `src/ring/slots.rs` | the table of what is in flight and its state machine: no I/O, no foreign code, runs under miri |
| `src/ring/fd.rs` | `AsTarget`, `Target`, `with_target!`; `SharedFd` and its close |

## The path of an operation

1. `Handle::start` asks the operation for its entry, takes a slot and queues the entry with the slot in its `user_data`.
2. `Ring::submit` or `Ring::park` enters the kernel, then takes every completion off the queue. Each one changes its slot
   and may leave work: a waker to wake, an owner to call, dropped data to discard. The work is queued.
3. `Ring::deliver` does that work in order, one piece at a time.
4. The woken future takes the result out of the slot, which frees it.

## Invariants

- What the kernel may still use is never freed. It lives in the `Op`, then in the slot if the future is dropped, and is
  leaked if the ring closes before the kernel is done.
- No foreign code runs while the state (`Shared::core`) is borrowed: not wakers (clone, wake, drop), owners, operations or
  dropped data. `Handle::with_submitter` is the one exception, and using the ring inside it panics.
- Completions are delivered only by the `Ring`, never by a `Handle`. So nothing nests, and the order is the kernel's.
- A slot number is used again only with another generation, so a late cancel or an old `Token` reaches nothing.
- The extension is dropped after the ring is closed, so it can own memory registered with the kernel.
