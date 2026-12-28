# TODO

- Loom models of `GkRingArc` in the repository (they passed once in a scratch project): waits on the user, `loom` is a new
  development dependency (QA.md Q8).
- Crates for the other advanced features (QA.md Q3), each on its hook in `advanced`; `gk-ring-streams` has multishot receives and buffer
  rings: waits on the user to say which comes next. One that uses a hook newer than Linux 6.13 needs the same `cfg(kernel)`, which a build script sets only for its own crate.
- Left out because nobody listed them: vectored reads and writes of files, control data of messages (`sendmsg`/`recvmsg`), and what the standard
  library has only unstable (`linger`, `keepalive`, the credentials of a Unix peer): waits on a caller that needs one.
- Send the report of the empty Unix datagram (KERNEL_BUG.md) to the io_uring developers: waits on the user.
- `IoPoll` with a device that has queues for it: here only its refusal (`EOPNOTSUPP`) was seen, as the drive has none. Waits on the
  user: the parameter `nvme.poll_queues` of the kernel and a restart. `just test-watch asks_the_device` then checks the real read.
- A shutdown while an entry with `IO_DRAIN` waits (GOTCHAS.md): `IORING_REGISTER_SYNC_CANCEL` cancels without an entry and would get
  through. Waits on a caller that needs the flag.
- Compare speed with the source on real traffic, then decide on its tuning (PARITY.md P23): waits on the user.
- The timer of the kernel fills the completion queue while a thread does not drive its ring, with `TaskRun::Immediate` and `Cooperative`
  (GOTCHAS.md): give such rings no slot for it, as with `SqPoll`? It changes a decision of the user (QA.md Q46). Waits on the user.
