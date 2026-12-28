# CHANGELOG

Newest first. Format: [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), with the version as the git tag.

## [Unreleased]

### Added
- The io_uring core of `monoio-gatotkaca-zc` as a library without an executor: `ring` with its operation trait and hooks,
  `buf`, and the features `fs` and `net`. It needs Linux 6.13 and depends on `io-uring` and `libc`.
- Buffer traits that another crate can implement for foreign types such as `bytes::BytesMut`.
- Repository set-up: the check recipes and the documents. `just verify` includes `miri-fast` and every feature set.

### Fixed against the source
- GOTCHAS.md G1 to G5: an endless submit, lost wakes after a panic, 4 GiB buffers, `MSG_TRUNC`, long abstract names.

## Retired decisions

None.
