# AGENTS.md: `gk-ring-utils`

Scope: `crates/gk-ring-utils/`. The root `AGENTS.md` applies as well; this file adds what is particular to this crate.
Decision: `docs/QA.md` Q17.

## What the crate is
Building blocks that any gk-ring crate can use. Today one: `GkRingArc` (`src/arc.rs`), a 64-bit pointer to a value that
holds its own `u64` count, without weak pointers. An interface between crates is not a building block: it goes in
`gk-ring-contracts`.

## Dependencies
None.

## When to use `GkRingArc`
- For a struct of ours that threads share, in place of `Arc`. Declare it with `gk_ring_arc_struct!`, create it with `gk_ring_arc!`.
- Never in place of `Rc`: what stays on one thread keeps `Rc`, whose count is not atomic and so faster.
- `Arc` stays where a signature asks for it (`std::task::Wake`) or a caller brings it (`Arc<[u8]>`).

## Rules
- Only `arc.rs` touches a count. Its invariants are at the top of the file; a change keeps them or rewrites them.
- Each atomic ordering has its reason beside it. Loom models are not in the repository, for `loom` would be a new dependency
  (`docs/TODO.md`): a change to an ordering is checked with them in a scratch project, and `just miri-full` is run.

## Tests
In `src/arc.rs` what needs the count itself, in `tests/arc.rs` what code outside the crate can do. Both run under miri.
