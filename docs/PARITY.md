# Parity

A record of what was taken over from the source, not a contract (QA.md Q27): a simpler or faster design changes or drops a row.

Source: `../monoio-gatotkaca-zc` at commit `5d471bf`; paths are under `monoio/src/`. All rows were learned by reading the
source. `verified` rows were also run against it on 2026-12-28 (Linux 7.0): 547 cases through both, 400 of them generated
reads and writes, all ways to combine the open options, and sockets. Two answers differed: P42 and P54, as decided. The
program was thrown away. Evidence is named by its path under `crates/gatotkaca-iouring-core/`, unless it says another crate.

`decision`: same, change, drop, bug-kept, quirk-kept. `status`: open, ported, verified, dropped.

## Module inventory

`later`: not in this crate's basic scope; a later crate builds it on the hook named (Q3). `advanced` has the entries and registrations
for it (Q33).

| Module of the source | Lines | Goes to |
|---|---|---|
| `driver/uring/mod.rs`, `lifecycle.rs` | 5,900 | `ring` (rewritten smaller); when it is driven: `gatotkaca-iouring-scheduler` |
| `driver/uring/ignored.rs` | 280 | drop: a dropped operation's data is boxed (R8) |
| `driver/op.rs`, `op/submit.rs` | 310 | `ring`: the operation trait and its future |
| `driver/op/{read,write,open,fsync,statx}.rs` | 650 | `fs` (one buffer; vectored: later, operation trait) |
| `driver/op/{recv,send,accept,connect}.rs` | 1,020 | `net` (also vectored and with addresses; control data, eager send: later) |
| `driver/op/close.rs` | 60 | `ring`, with the shared fd |
| `driver/shared_fd.rs` | 970 | `ring`: a counted owned fd |
| `buf/io_buf.rs`, `slice.rs` | 960 | `gatotkaca-iouring-contracts`, `buf`: the two traits and one range view |
| `driver/op/{multishot,accept_multi,recv_multi}.rs`, `buf_ring.rs` | 3,370 | anew, on the hooks: `Pool` (Q40) and the setting `accept_multishot` (Q48), for messages `Pool::recv_from` (Q49) and the setting `udp_recv_from_multishot` (Q50), of `gatotkaca-iouring-streams` |
| `driver/op/send_zc.rs`, `msghdr_pool.rs` | 1,480 | later: stream hook, or a plain operation |
| `driver/{fixed_buf,fixed_files}.rs`, `op/fixed.rs` | 1,780 | later: registration access, `AsTarget`, extension of the scheduler |
| `driver/chain.rs`, `op/{link_timeout,send_recv}.rs` | 1,050 | later: linked submission |
| `driver/{thread,doorbell}.rs`, `uring/waker.rs`, `msg_ring/` | 2,600 | later: sleep hook, inbox |
| `driver/readiness.rs`, `op/poll.rs` | 1,560 | later: stream hook |
| `driver/ring.rs` | 230 | drop: Q9 |
| `driver/kernel.rs` | 230 | `ring`: one check when the ring is built; `build.rs`: the version decides which hooks there are (Q33) |
| `time/driver/` (parks until the next timer) | 3435 | the wheel: that of the crate `adaptif-gatotkaca-timers` (Q62). The driver: anew, `gatotkaca-iouring-scheduler/src/timers/ring.rs` (Q46) and `gatotkaca-iouring-scheduler/src/timers/mod.rs` (Q47). Left out: paused clocks, `Interval`, the coarse clock |
| `driver/op/{fadvise,mkdir,rename,symlink,unlink,splice,shutdown,sockopt,cancel_fd}.rs` | 540 | later: operation trait |
| `fs/`, `net/`, `io/`, `tls/` | 23,000 | drop: Q4 |
| `runtime`, `scheduler`, `task`, the rest of `time`, `multi_thread`, `builder`, `macros`; the shim, macro and bench crates | the rest | drop: Q19 |

## Ring

| id | behaviour | source | decision | status | evidence |
|---|---|---|---|---|---|
| P1 | An operation is queued when started and reaches the kernel at the next submit or park, or when the queue is full. | `uring/mod.rs` `push_op` | same | ported | `tests/ring.rs` p1 |
| P2 | Queue full: it is submitted to make room; if that fails, the operation ends with the error and its buffer comes back. | `reserve_sqes`, `op/submit.rs` | same | ported | `tests/ring.rs` p2; the scheduler makes the room (Q26): `gatotkaca-iouring-scheduler/src/tests.rs` p2, `tests/by_hand.rs` |
| P3 | `EAGAIN`/`EBUSY` from a submit: completions are reaped and it is tried again, but only while reaping makes progress; then the error is returned. | `UringInner::submit` | change: G1 | ported | `gatotkaca-iouring-scheduler/src/tests.rs` p3, against a scripted ring; `tests/ring.rs` p2_p3 passes through a full queue |
| P4 | `submit` never waits, and enters the kernel only if something is queued, task work is flagged or completions overflowed. | `nothing_to_enter` | same | ported | `crates/gatotkaca-iouring-scheduler/tests/driving.rs` p4; that it skips the kernel is by reading |
| P5 | `park` waits for at least one completion; it does not sleep if collected wakes are pending. | `inner_park` | same | ported | `crates/gatotkaca-iouring-scheduler/tests/driving.rs` p5 |
| P6 | `park_timeout`: a time-out is a normal return. | `wait` | same | ported | `crates/gatotkaca-iouring-scheduler/tests/driving.rs` p6 |
| P7 | A signal during a park is a normal return. | `wait`, `runtime.rs` `driver_failed` | change: the source returns `EINTR` and its runtime ignores it | ported | `crates/gatotkaca-iouring-scheduler/tests/driving.rs` p7 |
| P8 | An operation ends with its last completion (the one without `F_MORE`) and returns the first result. | `lifecycle.rs` `complete` | same | ported | `tests/ring.rs` p8, unit tests of `src/ring/slots.rs` |
| P9 | A negative result is an error with that errno. | `Ref::result` | same | ported | `tests/ring.rs` p9 |
| P10 | Dropping a future whose operation is in flight asks the kernel to cancel it; buffer and fd are kept until the last completion. | `drop_op_with` | same (the source has a feature to switch the cancel off: dropped) | ported | `tests/ring.rs` p10, unit tests of `src/ring/slots.rs` |
| P11 | A close is never cancelled. | `Close::SKIP_CANCEL` | same | ported | `tests/ring.rs` p11 |
| P12 | An fd delivered to an operation nobody waits for is closed. | `MaybeFd` | same, through the trait's `discard` | ported | unit tests of `src/ring/slots.rs`; `tests/fs.rs` and `tests/net.rs` p12 |
| P13 | Wakers, drops and handlers run while the ring's state is not borrowed, so they may use the ring. | `run_deferred` | same | ported | `crates/gatotkaca-iouring-scheduler/tests/driving.rs` p13 |
| P14 | Completions of one owner are delivered in the order they were posted, always. | `run_deferred`, "best effort" | change: guaranteed | ported | `tests/hooks.rs` p14; `gatotkaca-iouring-scheduler/tests/driving.rs` p14, where a part was reaped early |
| P15 | A panic in a waker or handler loses no other wake or completion. | `run_deferred` | change: G2 | ported | `crates/gatotkaca-iouring-scheduler/tests/driving.rs` p15; the source loses it (G2), run on its own |
| P16 | Dropping the ring cancels what is in flight and waits up to 2 s (a setting) for the last completions; memory the kernel may still use after that is leaked, never freed. | `shutdown`, `final_drain` | same | ported | `crates/gatotkaca-iouring-scheduler/tests/driving.rs` p16, unit tests of `src/ring/slots.rs` (the leak) |
| P17 | Dropping the ring wakes the waiting tasks; their operations end with their real result, or `ECANCELED`. | `shutdown` | change: the source drops its own tasks instead; there is no executor here | ported | `crates/gatotkaca-iouring-scheduler/tests/driving.rs` p17 |
| P18 | The 10 s wait for marked writes at shutdown. | `SHUTDOWN_FINISH_WAIT` | drop: only the staged file writes used it. An extension can (`hold_shutdown`, Q37) | dropped | the hook: `crates/gatotkaca-iouring-scheduler/tests/runtime.rs` |
| P19 | Setup: `SINGLE_ISSUER`, `DEFER_TASKRUN`, `TASKRUN_FLAG`; 1024 entries. The size, and when completions are finished, are settings (Q21). | `builder.rs`, `DEFAULT_ENTRIES` | same | ported | `tests/by_hand.rs`, `crates/gatotkaca-iouring-scheduler/tests/settings.rs` |
| P20 | Setup: `SUBMIT_ALL`, so one bad entry does not stop the ones after it, unless set otherwise. | not set | change | ported | `crates/gatotkaca-iouring-scheduler/tests/settings.rs` |
| P21 | Completion queue size: 2048, and at least twice what `entries` is set to, unless set (Q25). | `builder.rs` (a larger minimum) | change | ported | by reading, `Ring::build` |
| P22 | A kernel without the needed features is refused with `Unsupported`. | `check_min_kernel` | same | ported | by reading: no older kernel at hand |
| P23 | Bounded drain, batching wait, submit batch, counters. | `EnterConfig`, `DriverStats` | drop: R8. An extension can: `again`; `wait`; a small `entries` in `settings`; `Round` and `Handle::backlog` (Q37) | dropped | the hooks: `crates/gatotkaca-iouring-scheduler/tests/runtime.rs` |
| P25 | Registered ring fd, `SQPOLL`, `IOPOLL`. | `EnterConfig`, `builder.rs` | the first same: on, and without it if there is no place (Q35). The others change: an error instead of a warning (Q34) | ported | `tests/advanced.rs`, `tests/by_hand.rs`, `crates/gatotkaca-iouring-scheduler/tests/settings.rs` |
| P24 | A stale handle to a finished operation reaches nothing. | none: slot numbers are reused | change: the number carries a generation | ported | unit tests of `src/ring/slots.rs` |

## Shared fd, `fs`, `net`

| id | behaviour | source | decision | status | evidence |
|---|---|---|---|---|---|
| P30 | An operation in flight keeps its file open. | `shared_fd.rs` | same | ported | `tests/ring.rs` p10 |
| P31 | Dropping the last handle closes the fd with `close(2)`. | `start_close` | change: Q10 | ported | `tests/ring.rs` p31 |
| P32 | An explicit close goes through the ring and returns its error. | `SharedFd::close` (ignores it) | change: Q10 | ported | `tests/ring.rs` p32 |
| P33 | An explicit close while other handles exist is refused and gives the handle back. | `SharedFd::close` (waits for them) | change: no hidden wait | ported | `tests/ring.rs` p33 |
| P40 | `read_at`/`write_at` at an offset; one past `i64::MAX` is `InvalidInput`. | `ReadAt`, `WriteAt` | same | verified | `tests/fs.rs` p40; side by side |
| P41 | `read`/`write` use and move the file position (offset -1). | `Read`, `Write` | same | ported | `tests/fs.rs` p41 |
| P42 | A buffer of 4 GiB or more is a short transfer. | `as _` to `u32` | change: G3 | verified | `tests/fs.rs` p42; side by side: the source returns 0 |
| P43 | A read fills from the start of the buffer, up to its capacity, and sets its length to what was read. | `read_result!`, `IoBufMut` | same | verified | `tests/fs.rs` p43; side by side |
| P57 | `Bytes` and `BytesMut` can be sent from where they are, and received into. | `buf/io_buf.rs` (feature `bytes`) | change: `ring_bytes` of `gatotkaca-iouring-streams`, Q13, Q61 | ported | `crates/gatotkaca-iouring-streams/tests/bytes.rs` p57, p58 |
| P58 | A read into a `BytesMut` obeys P43 and may use all its room. | `IoBufMut for BytesMut` | change: G6, G7 | ported | `crates/gatotkaca-iouring-streams/tests/bytes.rs` p58 (also under miri) |
| P59 | A part of a buffer is made with `into_slice` and `into_slice_mut`. | `IoBuf::slice`, `IoBufMut::slice_mut` | change: with the trait in scope, `slice` hid `Bytes::slice`; a range that does not fit is an error with the buffer in it, not a panic (Q23) | ported | `crates/gatotkaca-iouring-streams/tests/bytes.rs` p59 |
| P44 | Open: flags and mode, relative to the working directory, `O_CLOEXEC` unless set otherwise. | `Open` | same | verified | `tests/fs.rs` p44; side by side (`O_CLOEXEC` and the mode: ours only) |
| P45 | A path with a NUL byte is `InvalidInput`. | `util.rs` `cstr` | same | verified | `tests/fs.rs` p45; side by side |
| P46 | `fsync` and `fdatasync`. No ordering against writes in flight, as documented. | `Fsync` | same | verified | `tests/fs.rs` p46; side by side |
| P47 | `statx` by fd and by path (`STATX_ALL`). | `Statx` | same | verified | `tests/fs.rs` p47; side by side |
| P50 | `recv` with `MSG_*` flags; 0 is the end of the stream. | `Recv` | same | verified | `tests/net.rs` p50; side by side |
| P51 | `send` with `MSG_*` flags and `MSG_NOSIGNAL` unless set otherwise. | `Send` | same: Q22 | verified | `tests/net.rs` p51; side by side |
| P52 | `accept` returns the socket and the peer address, `SOCK_CLOEXEC` unless set otherwise. | `Accept` | change: Q22 | verified | `tests/net.rs` p52; side by side (IPv4) |
| P53 | `connect` to IPv4, IPv6 and Unix addresses. | `Connect`, `ConnectUnix` | same | verified | `tests/net.rs` p53; side by side (IPv4) |
| P54 | `recv` with `MSG_TRUNC` returns the kernel's count and shows only bytes that were written, or zeros. | `Recv` | change: G4 | verified | `tests/net.rs` p50; side by side: the source shows old memory |
| P55 | An abstract Unix name may have 107 bytes. | `socket_addr` | change: G5 | ported | unit test in `src/net.rs` |
| P56 | A peer address of another family, or a Unix path without an end mark, does not lose the connection. | `from_parts` (panics on another family) | change | ported | unit test in `src/net.rs` |
