# AGENTS.md: `adaptif-gatotkaca-iouring`

Scope: `crates/adaptif-gatotkaca-iouring/`. The root `AGENTS.md` applies as well; this file adds what is particular to this crate.
Decision: `docs/QA.md` Q60.

## What the crate is
The one library that users depend on, and the one that goes to crates.io under this name. It has no code of its own: each Cargo feature
brings one `gatotkaca-iouring-*` crate in, and `src/lib.rs` names it as a module. The only exception is `with_target!`.

## Rules
- **Every gate is in `src/lib.rs`**, one `#[cfg(feature = "…")]` for each module, and nowhere else (the user's rule). The crates behind it
  are gated by being optional dependencies; only `gatotkaca-iouring-core` has features of its own (`fs`, `net`), which the features of the same name here turn on.
- **A feature lists every feature whose module its interface names**, so that any single feature builds alone. `just check` builds each one
  alone and with none, and fails if the list of features in `Cargo.toml` and in the `Justfile` differ in number.
- **Everything is on by default** (the user's decision): the README works as written. A new feature is added to `default`.
- **A new crate of the workspace** gets a feature, a line in `src/lib.rs`, in the table at its top and in that of the README, a name in
  `tests/paths.rs`, and its place in the loop of `just check`.
- **No logic here.** What is more than a re-export belongs in the crate it is about.
- `bytes` and `io_uring` are re-exported, because their types are in the interface: one who depends on this crate alone names them through it.
  `gatotkaca-iouring-core` itself still re-exports nothing (Q52).
- `with_target!` is written out again here, because the one of `gatotkaca-iouring-core` names `gatotkaca_iouring_contracts` and `io_uring` as crates of its
  caller. A change to one is made to both; `tests/paths.rs` builds an entry with this one.

## Publishing
The user's decision each time. crates.io takes no dependency by path alone, so the `gatotkaca-iouring-*` crates are published too, under their own names
and with the version the root `Cargo.toml` names: `cargo publish --workspace` sends them in the order of their dependencies, this one last.
- All crates have one version. A release raises it in the root `Cargo.toml`, twice: for the workspace, and for each `gatotkaca-iouring-*` dependency.
- A dev-dependency on a crate of ours is by path alone, without a version: cargo leaves it out of what is published. With a version,
  `gatotkaca-iouring-core` would need `gatotkaca-iouring-scheduler` on crates.io, which needs `gatotkaca-iouring-core`.
- `LICENSE-*` and `NOTICE` in each crate are links to those of the repository, and go into each package as files. `AGENTS.md` and `CLAUDE.md` do not.
- `README.md` in each crate is its page on crates.io and goes into its package; the one of this library is the root `README.md`.
- `cargo publish --workspace --dry-run` first. What is published cannot be taken back, only yanked.

## Tests
- `tests/paths.rs` names one thing of each module, and no other crate.
- The examples of the READMEs (the root one and those of each `gatotkaca-iouring-*` crate) are the doctests of this crate, with all features.
