# TODO

- A crate that plugs `bytes` in (QA.md Q13; the code is in `tests/bytes.rs`): waits on the user.
- Crates for the advanced features (QA.md Q3), each on its hook: waits on the user to say which comes first.
- Left out because nobody listed them (vectored I/O, `sendmsg`/`recvmsg`, `shutdown`): waits on a caller that needs one.
- Compare speed with the source on real traffic, then decide on its tuning (PARITY.md P23): waits on the user.
