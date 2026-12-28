# TODO

- Loom models of `GkRingArc` in the repository (they passed once in a scratch project): waits on the user, `loom` is a new
  development dependency (QA.md Q8).
- Crates for the advanced features (QA.md Q3), each on its hook in `advanced`: waits on the user to say which
  comes first. One that uses a hook newer than Linux 6.13 needs the same `cfg(kernel)`, which a build script sets only for its own crate.
- Left out because nobody listed them (vectored I/O, `sendmsg`/`recvmsg`, `shutdown`): waits on a caller that needs one.
- Compare speed with the source on real traffic, then decide on its tuning (PARITY.md P23): waits on the user.
