# AGENTS.md: `gk-ring-streams`

Scope: `crates/gk-ring-streams/`. The root `AGENTS.md` applies as well; this file adds what is particular to this crate.
Decisions: `docs/QA.md` Q40, Q41.

## What the crate is
Files and sockets as streams of chunks in `BytesMut`, on the hooks of `gk-ring-core`. `src/file.rs`: `read_file`, for files with an end.
`src/pool.rs`: `Pool` and its `Receiver`, multishot for sockets, pipes and terminals. `src/buffers.rs`: the memory of a pool. `for_each` of
both is the task. There is no executor.

## Dependencies
`gk-ring-contracts`, `gk-ring-core` (with `fs` and `net`), `gk-ring-bytes`, `bytes` and `libc`. The scheduler is only for the tests.

## Invariants
- `buffers.rs` makes no system call, so that miri can run it. The entries of the ring are written through raw pointers: the kernel reads the
  tail, which lies in the first of them, at any time.
- The kernel may write to a buffer from `publish` until `take`. Meanwhile it is in `slots`, where nobody touches it.
- What `take` hands out is given back exactly once, also if its bytes were kept (`Receiver::lent`). An ordinary read is not of the pool.
- The group is freed only after it was unregistered, or when the ring is closed. Each stream in flight keeps it, through the ring.
- A stream never waits for a buffer of the pool: without one it does an ordinary read. So streams that hold chunks block nobody.
- No multishot on a ring with `SqPoll`: the kernel can lose the end of a stream (`docs/GOTCHAS.md`).
- A dropped stream cancels with `Handle::cancel_or_later`: nobody else knows of its entry.
- Nothing is borrowed while code of the executor runs (cloning, waking and dropping a waker). After a waker was stored, the state is looked
  at again.
- A chunk is never longer than its setting says: a `BytesMut` can have more room than was asked for (`Room`).

## Tests
`tests/file.rs`, `tests/pool.rs`; the settings are in `gk-ring-scheduler/tests/settings.rs`. `tests/storm.rs` is random work on random settings:
run it longer after a change to `pool.rs` or `buffers.rs`: `STREAM_SEEDS=12000 cargo test --release -p gk-ring-streams --test storm`
(about 50 s). The unit tests of `src/buffers.rs` run under miri.
