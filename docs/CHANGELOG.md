# CHANGELOG

Newest first. Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), with the version as the git tag.

## [Unreleased]

### Added
- A Cargo workspace: `gk-ring-core`, and `gk-ring-bytes` for the buffers of `bytes`.
- `gk-ring-core`: the io_uring core of `monoio-gatotkaca-zc` as a library without an executor: `ring` with its operation trait and hooks,
  `buf`, and the features `fs` and `net`. It needs Linux 6.13 and depends on `gk-ring-utils`, `io-uring` and `libc`.
- `gk-ring-utils` with `GkRingArc`, an intrusive pointer with a `u64` count and no weak pointers, adapted from `GkArc` of
  `adaptif-gatotkaca-threadpool`. `gk-ring-core` uses it instead of `Rc` for its shared state and for `SharedFd`, which can
  now go to other threads.
- Buffer traits that another crate can implement for foreign types such as `bytes::BytesMut`.
- Repository set-up: the check recipes and the documents. `just verify` includes `miri-fast` and every feature set.

### Fixed against the source
- GOTCHAS.md G1 to G5: an endless submit, lost wakes after a panic, 4 GiB buffers, `MSG_TRUNC`, long abstract names.

## Retired decisions

- Q1 (2026-12-28, user): one library crate, a workspace can come later. Replaced by Q15 the same day.
- Q6 (2026-12-28, user): one crate with modules `ring`, `fs` and `net`. Q15 keeps that as the crate `gk-ring-core`.
- Q14 (2026-12-28, user): the workspace with crates named `ring-core` and `ring-bytes`. Q15 is the same with the prefix `gk-`.
