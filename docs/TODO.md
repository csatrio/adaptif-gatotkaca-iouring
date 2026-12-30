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
- After a shutdown that gave up, a read, write or connect of a socket of `gk_ring_streams::net` that was in flight is woken and stays pending (Q58): its
  buffer cannot come back. Those without a buffer of the caller (`accept`, `connect`) could end with `NotConnected`. Waits on a caller that needs it.
- `GlobalTimer`: if `epoll_pwait2` failed again and again, its thread would not sleep (`global.rs` passes over the error). Read only, never seen:
  waits on a way to plant that fault.
