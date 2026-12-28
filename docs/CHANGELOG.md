# CHANGELOG

Newest first. Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), with the version as the git tag.

## [Unreleased]

### Added
- A Cargo workspace: `ring-core`, and `ring-bytes` for the buffers of `bytes`.
- `ring-core`: the io_uring core of `monoio-gatotkaca-zc` as a library without an executor: `ring` with its operation trait and hooks,
  `buf`, and the features `fs` and `net`. It needs Linux 6.13 and depends on `io-uring` and `libc`.
- Buffer traits that another crate can implement for foreign types such as `bytes::BytesMut`.
- Repository set-up: the check recipes and the documents. `just verify` includes `miri-fast` and every feature set.

### Fixed against the source
- GOTCHAS.md G1 to G5: an endless submit, lost wakes after a panic, 4 GiB buffers, `MSG_TRUNC`, long abstract names.

## Retired decisions

- Q1 (2026-12-28, user): one library crate, a workspace can come later. Replaced by Q14 the same day.
- Q6 (2026-12-28, user): one crate with modules `ring`, `fs` and `net`. Q14 keeps that as the crate `ring-core`.
