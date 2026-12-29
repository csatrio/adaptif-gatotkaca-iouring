# AGENTS.md: `gk-ring-bytes`

Scope: `crates/gk-ring-bytes/`. The root `AGENTS.md` applies as well; this file adds what is particular to this crate.
Decisions: `docs/QA.md` Q13 and Q57.

## What the crate is
The buffer traits of `gk-ring-contracts`, implemented for `bytes::Bytes` and `bytes::BytesMut`: the one shared adapter, so that
no two crates of a program implement them and the compiler has to ask which. It has nothing to call: all is in `src/lib.rs`.

## Dependencies
`gk-ring-contracts` and `bytes`, with a minimum and no upper limit (Q57): it must be the same crate as that of the callers. The
core and the scheduler are only for the tests.

## Rules
- `ForBytes` is the type every implementation here takes as `By`. Do not add a second one.
- `BytesMut::as_mut_ptr` may not be used past the initialized bytes: `write_ptr` takes the pointer of the spare room
  (`docs/GOTCHAS.md` G7).
- `set_init` sets the length, also to a smaller one, as for `Vec` (G6).

## Tests
`tests/bytes.rs`: rows P57 to P59. All but the last test also run under miri, which is what checks the pointers: `just
miri-fast p58`.
