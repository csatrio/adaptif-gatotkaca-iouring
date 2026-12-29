# AGENTS.md: `gk-ring-contracts`

Scope: `crates/gk-ring-contracts/`. The root `AGENTS.md` applies as well; this file adds what is particular to this crate.
Decisions: `docs/QA.md` Q20, Q21, Q23, Q25, Q29, Q46, Q52 and Q53.

## What the crate is
The interfaces between the gk-ring crates: traits, and the plain data that goes through them. One module per subject, which is a directory:
`mod.rs` says what it is about and names what is public, and each file beside it holds one part and is private. The modules: `buf`
(buffers), `target` (how an operation names its file), `completion` (what the kernel answered, and who is told), `work` (what
completions leave to do, and where the ring puts it), `timer` (until when, and who keeps the timers), `errors` (`RingError`, why a ring refuses something), `builder` (`GkRingBuilder`, every setting and its default).

## Dependencies
None, of any kind: not even a dev-dependency or another crate of this workspace. `just check` refuses one.

## Rules
- A trait or a plain data type that a second crate implements, calls or passes on goes here. Every crate imports it
  from here, and `gk-ring-core` re-exports none (Q52).
- No implementation goes here: no state, no I/O, no decision. The buffers of the standard library are the exception, because
  only the crate of a trait may implement it for them.
- `GkRingBuilder` is the one place for a default, and each is a concrete value, never `None` (Q25). A new setting gets a public field that documents what it does, its default and
  its limits, a setter, and a test in `gk-ring-scheduler/tests/settings.rs`. It is data: whoever reads it checks the values and
  returns an error for a wrong one.
- A new error is a variant of `RingError`. If a running program can meet it, it converts to a constant (an `ErrorKind` or an errno,
  no text), and the documentation of the function says when it comes. Only what building a ring meets keeps a text.
- A type that needs `io-uring` in its definition stays in `gk-ring-core` (`Operation`, `with_target!`). So does one whose private
  fields guard something, such as `Token`.
- A change here changes every crate: `just verify` builds them all.
- An `unsafe trait` states what an implementor must promise, under `# Safety`. A safe trait must not be able to cause undefined
  behaviour, whatever its implementation does.

## Tests
In the module they test, and run by miri (`just miri-fast buf`): `buf` holds the pointer arithmetic of the buffers.
