# TODO

- Loom models of `GkRingArc` in the repository (they passed once in a scratch project): waits on the user, `loom` is a new
  development dependency (QA.md Q8).
- Crates for the other advanced features (QA.md Q3), each on its hook in `advanced`; `gk-ring-streams` has multishot receives and buffer
  rings: waits on the user to say which comes next. One that uses a hook newer than Linux 6.13 needs the same `cfg(kernel)`, which a build script sets only for its own crate.
- Left out because nobody listed them: vectored reads and writes of files, control data of messages (`sendmsg`/`recvmsg`), and what the standard
  library has only unstable, but for the options that `SocketOptions` sets (the credentials of a Unix peer): waits on a caller that needs one.
- One crate on crates.io from the crates of this workspace (Q52): `with_target!` names `::gk_ring_contracts` and `::io_uring`, which have to be paths
  of that crate then. Waits on the user.
- Send the report of the empty Unix datagram (KERNEL_BUG.md) to the io_uring developers: waits on the user.
- `IoPoll` with a device that has queues for it: here only its refusal (`EOPNOTSUPP`) was seen, as the drive has none. Waits on the
  user: the parameter `nvme.poll_queues` of the kernel and a restart. `just test-watch asks_the_device` then checks the real read.
- A shutdown while an entry with `IO_DRAIN` waits (GOTCHAS.md): `IORING_REGISTER_SYNC_CANCEL` cancels without an entry and would get
  through. Waits on a caller that needs the flag.
- `libc` 1.0 (Q57): `epoll_event` in `gk-ring-timers` has other fields there, and what fails behind that was not seen. Waits on its stable release, and on
  `io-uring` using it.
- Compare speed with the source on real traffic, then decide on its tuning (PARITY.md P23): waits on the user.
- A shutdown that gives up (`shutdown_wait` over, or a `Ring` dropped without one) wakes nobody who waits for an operation or for what a multishot
  entry brings (`accept`, a UDP receive, `next` of a pool): a task without a time limit sleeps on, though its next poll would say `NotConnected`.
  Nothing tells an owner that its ring was closed. `who_waits_is_woken_by_a_shutdown_that_does_not_wait` in `gk-ring-streams/tests/given_up.rs`
  shows it and is ignored. Waits on the user: whether `Completions` gets a way to hear of the end.
- `GlobalTimer`: if `epoll_pwait2` failed again and again, its thread would not sleep (`global.rs` passes over the error). Read only, never seen:
  waits on a way to plant that fault.
