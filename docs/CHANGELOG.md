# CHANGELOG

Newest first. Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), with the version as the git tag.

## [Unreleased]

## [0.3.0] - 2027-01-02

The file of the standard library on the ring, with a file lock; a README for each crate; and the crates renamed
`gatotkaca-iouring-*`, with the one library at the root of the repository. All crates are 0.3.0.

### Added
- `streams::fs` with `File`, `OpenOptions`, `Metadata` and `FileType`: the file of the standard library on the ring (Q66). It has the methods of
  `std::fs::File`, `Read`, `Write`, `Seek` and `FileExt`; what can wait is `async`. `read_file` and `Pool::read` take a `File`.
- `streams::fs::FileLock`: a file that is locked for as long as it is held (Q67), also against programs that lock with `fcntl(2)`. `OpenOptions` has
  `open_locked` and `try_open_locked` for it.
- The setting `lock_retry`: how soon `File::lock` and `FileLock::lock` try again.
- `fs::ftruncate`, `fs::read_vectored` and `fs::write_vectored`.
- `RingError::Unsupported`, of the kind `Unsupported`: the file system does not have what was asked for.
- A `README.md` for each `gatotkaca-iouring-*` crate, with its purpose, features, examples and what it needs; it is the
  page crates.io shows for it, and its examples are doctests of `adaptif-gatotkaca-iouring`.

### Changed
- The root package is `adaptif-gatotkaca-iouring` itself: its `Cargo.toml`, `src/` and `tests/` are at the root, and the
  `gatotkaca-iouring-*` crates stay under `crates/`. Nothing changes for who depends on it.
- Breaking for who used `gatotkaca-iouring-timers` directly: it is gone, and its items are in the module `timers` of
  `gatotkaca-iouring-scheduler` (Q65), at `gatotkaca_iouring_scheduler::timers`. The path through `adaptif-gatotkaca-iouring`
  stays `adaptif_gatotkaca_iouring::timers`; its feature `timers` now brings the scheduler in.
- Breaking: the crates that had the `gk-ring-*` prefix are named `gatotkaca-iouring-*` (Q64), and their Cargo packages and
  Rust crate names follow: `gatotkaca_iouring_contracts`, `gatotkaca_iouring_core`, `gatotkaca_iouring_scheduler`,
  `gatotkaca_iouring_streams`, `gatotkaca_iouring_timers`. The paths through `adaptif-gatotkaca-iouring` do not change.

### Removed
- Breaking: the crate `gatotkaca-iouring-timers` (Q65).

## [0.2.0] - 2027-01-01

Fewer crates: `gk-ring-bytes`, `gk-ring-utils` and `gk-timer-wheel` are gone, and the timers are those of `adaptif-gatotkaca-timers`. All crates
are 0.2.0. The 0.1.0 of the three stays on crates.io, where the 0.1.0 of the others needs it, and gets no further versions.

### Changed
- Breaking: the timers are those of the crate `adaptif-gatotkaca-timers` 0.1.0 (Q62), a new dependency of `gatotkaca-iouring-core`, `gatotkaca-iouring-scheduler` and
  `gatotkaca-iouring-timers`.
  - `Sleep` and `Timeout` have to be pinned (`std::pin::pin!` or `Box::pin`) to be polled by hand, and `Sleep::reset` takes `Pin<&mut Self>`. `.await`
    is as before.
  - `Deadline`, `Timers`, `TimerFuture` and `TimerError` are those of that crate, at `gatotkaca_iouring_timers` and `adaptif_gatotkaca_iouring::timers`.
    `Timers` makes a future (`timer(end)`).
  - `WorkQueue::timers` returns `&dyn Any`.
  - A waker of a timer of a ring that panics no longer leaves the other due ones for the next round: they are woken, and then the panic goes on.
  - `Sleep::reset` to a time that the timers are past wakes the task within the call.
- What `gk-ring-bytes` held is `gatotkaca_iouring_streams::ring_bytes` (Q61), which without the default feature `io` needs no ring. The paths of
  `adaptif-gatotkaca-iouring` and its feature `bytes` are the same.
- What threads share is in an `Arc` (Q63).

### Removed
All breaking.
- The crate `gk-ring-bytes`.
- The crate `gk-ring-utils` with `GkRingArc`, and the feature `utils` and the module `utils` of the one library. Use `Arc`.
- The crate `gk-timer-wheel`, and the feature `timer-wheel` and the module `timer_wheel` of the one library.
- `poll_timer`, `move_timer`, `drop_timer`, `Timer`, `NoTimers`, `gatotkaca_iouring_contracts::timer` and `RingError::NoTimers`.

## [0.1.0] - 2026-12-30

The first tag, and the first version on crates.io: `adaptif-gatotkaca-iouring`, and the `gk-*` crates it is made of.

### Added
- Credits and notices for a public repository: the README thanks ByteDance and the Monoio contributors, whose io_uring driver the ring grew out of, and
  the Tokio team, for the `io-uring` crate and the timer wheel. `NOTICE` names Monoio as what the code is adapted from, with its MIT notice;
  `LICENSE-MIT` and `LICENSE-APACHE` are those of this project, as in the other `adaptif-gatotkaca-*` crates.
- `adaptif-gatotkaca-iouring`: the one library to depend on (Q60). Each part is a Cargo feature and a module of it: `ring` (with `advanced`,
  `io_uring` and `with_target!`), `fs`, `net`, `scheduler`, `bytes`, `timers`, `streams`, `contracts`, `utils`, `timer-wheel`. All are on by default, and
  with `default-features = false` only what is named is compiled. The README and its examples use this crate alone. Breaking for who used the
  `gk-*` crates by name: they are still there, and the paths are those of the modules now (`gatotkaca_iouring_scheduler::Scheduler` is
  `adaptif_gatotkaca_iouring::scheduler::Scheduler`, and what was in `gatotkaca_iouring_core` is at the top).
- A Cargo workspace: `gatotkaca-iouring-core`, and `gk-ring-bytes` for the buffers of `bytes`.
- `gatotkaca-iouring-contracts`: the interfaces between the crates, without dependencies, and `GkRingBuilder`, which holds every setting.
- `gatotkaca-iouring-scheduler`: `Scheduler` drives a ring (submit, park, shutdown), with `Extension`.
- `gatotkaca-iouring-core`: the io_uring core of `monoio-gatotkaca-zc` as a library without an executor: `ring` with its operation trait and hooks,
  `buf`, and the features `fs` and `net`. It needs Linux 6.13 and depends on `io-uring` and `libc`.
- `gk-ring-utils` with `GkRingArc`, an intrusive pointer with a `u64` count and no weak pointers, adapted from `GkArc` of
  `adaptif-gatotkaca-threadpool`.
- Buffer traits that another crate can implement for foreign types such as `bytes::BytesMut`.
- `into_slice` and `into_slice_mut` return an error with the buffer in it for a range that does not fit. No `unwrap` or `expect` in
  any crate (Q23), and a reason beside each call that only has `unwrap` in its name (Q24).
- Every setting of `GkRingBuilder` has a concrete default, and a timeout is a `Duration`: no `Option` in the interface of the ring, and
  two inside it (Q25).
- The core retries nothing; `gatotkaca-iouring-scheduler` makes room in a full queue and tries again (Q26).
- The ring is built without the index array of the submission queue (`IORING_SETUP_NO_SQARRAY`).
- The table of what is in flight is a raw array with a slot for each entry of the completion queue (Q30): a NOP takes 123 ns, and took
  147 with the first table.
- The work of a completion is done straight from the kernel's queue, through `Ring::reap_one` (Q32): a NOP takes 116 ns against 123.
- `gatotkaca_iouring_core::advanced`: hooks for multishot, provided buffers, zero-copy and vectored sends, registered buffers and files, chains,
  messages to a ring from any thread, futexes and socket options. Each exists only if the kernel has the feature, or that of
  `GK_RING_KERNEL` (Q33).
- `SqPoll` and `IoPoll`, settings of the ring (Q34).
- A ring registers its own descriptor, which saves about 40 ns of each system call: the setting `register_ring_fd`, on by default (Q35).
- `Extension::settings`: an extension can ask for what is fixed when the ring is built, such as `SqPoll`. Its documentation says where
  each feature of `advanced` belongs in an extension (Q36).
- `Extension` can hold what the source's driver does: `limit` for timers, `again` for a bounded drain, `Round` in `after_reap` and
  `Handle::backlog` for counters, `hold_shutdown` for writes that finish at the end (Q37).
- `Extension::publish`, called before every enter of the kernel, and `Ring::wait`, which sleeps without submitting. No crate calls
  `thread::sleep`; the setting `shutdown_error_pause` is gone (Q38).
- `GkRingBuilder::cancel_retry`, `WorkQueue::cancel_later`, `Reaped::Cancel` and `Ring::cancel_again`: a cancel that missed is asked for
  again (Q39). `Ring::close` returns how much the kernel is not done with.
- `gatotkaca-iouring-streams`: `read_file`, and `Pool` with `recv` and `read`, which bring files, sockets, pipes and terminals as chunks in `BytesMut`,
  one by one or to a handler (`for_each`). The settings `file_chunk`, `pool_buffers`, `pool_ready` and `pool_buffer_size` (Q40, Q41).
- `IoBufMut::into_spare`, to receive behind what a buffer holds; `advanced::read_multi`; `Handle::cancel_or_later`, for a `drop`.
- `gatotkaca_iouring_streams::net`: `TcpListener`, `TcpStream`, `UdpSocket`, `UnixListener`, `UnixStream` and `UnixDatagram`, which behave like those of
  the standard library (Q42), and the setting `send_retry` (Q43).
- The settings `accept_multishot` and `accept_ahead`: a `TcpListener` or `UnixListener` accepts all its connections with one entry (Q48).
- The settings `udp_recv_from_multishot` and `udp_recv_from_ahead`: a `UdpSocket` receives all its messages with one entry (Q50). `Handle::is_same`.
- The setting `stop_idle_multishot`, on by default: a multishot entry that no task waits for gives its slot to an operation that waits for one
  (Q51). For it `Idle`, `WorkQueue::offer_slot` and `withdraw_slot`, `Handle::offer_slot`, `withdraw_slot` and `has_waiting`.
- `Pool::recv_from`: all messages of a `UdpSocket` or `UnixDatagram` from one entry, each with its sender (Q49). For it `advanced::recv_msg_multi`,
  `Address::from_bytes` and the trait `net::MessageSocket`.
- The streams of a pool find the end of a Unix stream that comes right behind much data (Q44). The time limits of `net` count from the call, and
  those of a listener hold for it and its connections.
- Timers, on a wheel: `gk-timer-wheel` (Q45), those of a ring (Q46), and `gatotkaca-iouring-timers` with `sleep`, `timeout` and `GlobalTimer`, for deadlines
  that hold for several threads (Q47). The settings `timer_tick` and `timer_slot`. By default a ring keeps one of its slots for them.
- The time limits of `net` are timers of the ring: they need no slot, and cost a read about 90 ns and not 1180. They are up to a tick late.
- `Handle::start_for_inbox`, `advanced::Alarm`, `WorkQueue::timers` and `RingError::NoTimers`.
- `gatotkaca_iouring_core::net`: `recv_from`, `send_to`, `recv_vectored` and `send_vectored`. `Op::cancel` stops an operation and still tells what it
  did. `RingError` has `WouldBlock`, `TimedOut` and `Cancelled`. A Unix path that fills its whole field is cut by a byte, as in the standard
  library, and was `Address::Other` before.
- Operations beyond the slots of the ring wait in line in `gatotkaca-iouring-scheduler` (Q31).
- `bind`, `bind_addr`, `connect`, `connect_addr` and `connect_timeout` of `gatotkaca_iouring_streams::net` take `&SocketOptions` as their last argument (Q54);
  without options that is `&SocketOptions::new()`. For it `SocketOptions::is_empty` and `Address::to_bytes`.
- `gatotkaca_iouring_contracts::socket::SocketOptions`: the options of TCP, UDP and Unix sockets, without a dependency (Q53).
- `gatotkaca-iouring-core` re-exports nothing any more (Q52): import the buffers, settings, completions and the like from `gatotkaca_iouring_contracts`, and the
  entries from `io_uring`. `with_target!` needs both crates where it is used. `gatotkaca_iouring_core::buf`, `gatotkaca_iouring_core::io_uring`,
  `gatotkaca_iouring_core::ring::GkRingBuilder` and `gatotkaca_iouring_core::advanced::SqPoll` are gone, for example.
- `RingError` in `gatotkaca-iouring-contracts`: the errors the crates make themselves are constants and allocate nothing while a ring runs
  (Q29). A closed ring is the kind `NotConnected`.
- Repository set-up: the check recipes and the documents. `just verify` includes `miri-fast` and every feature set.
- `Op::set_aside` with `WhileAside`: an operation that nobody waits for at the moment gives its slot back once the kernel is done (Q55).
- `Missed`, which `WorkQueue::cancel_later` and `Reaped::Cancel` carry now: whether a cancel missed its target before.
- `connect` is limited by the `send_timeout` of its options (Q56).
- Dependencies have a minimum and no upper limit: `bytes` 1.9, `io-uring` 0.7.17. `libc` is any stable version from 0.2.160 on (Q57).

### Fixed
- A shutdown that gave up woke nobody who waited (Q58). New: `Completions::closed`, `Work::Lost` and `Work::Close`. `Ring::close` now hands work to the `WorkQueue`;
  a `match` on `Work` has two more arms.
- An operation without a buffer of the caller that was in flight when a shutdown gave up never ended: now `accept`, `connect`, `open`, `fsync`, `statx` and `close`
  end with `NotConnected` (Q59). New: `Operation::lost`, which an operation of another crate can have too. An operation that was set aside hears of the end as well.
  A read or write still stays pending: its buffer cannot come back.
- Found by a bug hunt on cancelling and on memory over time, each in `GOTCHAS.md`: with a `cancel_retry` of `Duration::MAX` the scheduler kept a number for good for each
  cancel that missed twice; a `next` of a pool or of `read_file` that began after a shutdown had given up could wait for good; a stream of a pool kept the waker of a call
  that was given up. New tests count the bytes of a thread and the files of the process over many calls that are given up (`tests/memory.rs`, `tests/given_up.rs`).
- Found by a bug hunt on the scheduler and the sockets, each in `GOTCHAS.md`: streams that give up waiting, and files that are read ahead, could take every
  slot from what their own tasks do next; cancels that waited for others, were lost in a panic, or met a timer that was just going off; vectored calls without room or bytes.
- Timers of a ring: late or lost when the kernel refused the entry that tells it of them, late with a `Wait` for several completions, never woken if
  a panic came as the ring was dropped, and a waker kept by a closed ring. `Wait::at_most` no longer makes a `park_timeout` longer
  (GOTCHAS.md).
- Only `TaskRun::Deferred` rings keep a slot for the kernel's timer. With the others it filled the completion queue of a busy thread (Q46).
- Multishot (GOTCHAS.md): a multishot timeout, and one of several entries started together, could outlive its cancel. After a shutdown that
  did not wait for the kernel, an `accept`, a receive or a `next` waited for good. An error that `udp_recv_from_multishot` brought was not told
  by `take_error` and lost by `into_std`, and an `accept` could get the error of a call that was given up. New: `Handle::is_closed`.
- With as many multishot sockets or streams of a pool as slots, everything else waited for good (Q51).

### Fixed against the source
- GOTCHAS.md G1 to G5: an endless submit, lost wakes after a panic, 4 GiB buffers, `MSG_TRUNC`, long abstract names.

## Retired decisions

- Q15 (2026-12-28, user): the crates' prefix was `gk-`; now `gatotkaca-iouring-` (Q64). The rest of Q15 stays in Q64.
- Q17 (2026-12-28, user): `GkRingArc` in place of `Arc`, in `gk-ring-utils`. Replaced by Q63.
- Q45 (a wheel of our own, linked by numbers). Replaced by Q62.
- Part of Q15 and Q40 (`gk-ring-bytes` as a crate of its own, without a dependency on the core). Replaced by Q61.
- A part of Q34 (2026-12-28, agent): the descriptor of the ring is registered only by a call. Replaced by Q35 the same day.
- Q28 (2026-12-28, user; the design: agent): the table is built for the ordinary operation, in a `Vec` that grows, without `unsafe`.
  Replaced by Q30 the same day.
- A part of Q18 (2026-12-28, agent): 24 bits of an id for the slot and 32 for its generation. Q30 shares them by the size of the table.
- A part of Q25 (2026-12-28, agent): the setting `max_in_flight`, 2^24 by default. Gone with Q30: `completions` says how much can be
  open.
- A sentence of Q19 (2026-12-28, agent): the core submits a full submission queue by itself. Replaced by Q26 the same day.
- Q5 (2026-12-28, user): no executor; the ring has submit and park. Q19 keeps the first half and moves submit and park to
  `gatotkaca-iouring-scheduler`.
- Q11 (2026-12-28, user): send, open and accept always set `MSG_NOSIGNAL`, `O_CLOEXEC` and `SOCK_CLOEXEC`. Q22 keeps that as the
  default and makes each a setting.
- Q12 (2026-12-28, user): the hooks cover all the source's driver does, and an unused one costs nothing: the extension is a type
  parameter of the ring. Now of the scheduler (Q19).
- Q1 (2026-12-28, user): one library crate, a workspace can come later. Replaced by Q15 the same day.
- Q6 (2026-12-28, user): one crate with modules `ring`, `fs` and `net`. Q15 keeps that as the crate `gatotkaca-iouring-core`.
- Q14 (2026-12-28, user): the workspace with crates named `ring-core` and `ring-bytes`. Q15 is the same with the prefix `gk-`.
- Q16 (2026-12-28, user): `GkRingArc` replaces `Arc` and `Rc`, also inside the ring. Replaced by Q17 the same day: the atomic
  count made the ring slower than with `Rc`.
