# Precedence

A request from the user in the conversation wins over this file. Where the user asks for something this file forbids or
restricts, do what the user asked and say which rule was set aside. This file wins over any skill. Each crate has its own
`AGENTS.md`, which adds that crate's rules; where it and this file differ, the crate's file wins for work inside the crate.

**Conflicts.** When two instructions, rules or documents disagree and the order above does not settle it, do not follow
the first one you read and do not pick silently. Find which is more specific to the work, which is newer and which has a
recorded reason (`docs/QA.md`); apply that one and say in a line which you set aside and why. When the reasons are equal,
or the choice would change a decision the user made, ask the user as a clickable question, recommended option first.
Correct a document of ours that lost because it had gone stale, in the same change.

# Description

A Cargo workspace of Rust libraries around `gatotkaca-iouring-core`, a pure io_uring ring. Users depend on one crate, `adaptif-gatotkaca-iouring`,
which brings each of the others in as a feature (`docs/QA.md` Q60). The core is ported from the driver of
`monoio-gatotkaca-zc` (an io_uring-only, thread-per-core async runtime; a fork of bytedance/monoio), checked out at
`../monoio-gatotkaca-zc`. `just` runs every check. Before touching it: the core stays small and schedules nothing
(`docs/QA.md` Q19), and advanced features go in crates on top of its hooks (Q3); a new dependency is asked for first
(Q8); the source repository is read, never edited, from work here.

## Taking a request

Identify the context, the goal, the constraints (scope, limits, preferences) and the acceptance criteria. Do not invent
requirements; ask when ambiguity changes the implementation.

# The source is a reference

`../monoio-gatotkaca-zc` is a reference, not a contract (`docs/QA.md` Q27, the user's rule). Read it for ideas and for the
traps it found. Nothing here has to behave as it does, and its quirks and errors are not carried over: a simpler or faster
design wins. What is right is what the io_uring documentation says (`docs/PORTING.md` R5) and what our tests check.

`docs/PARITY.md` records which behaviours were taken over and what tests them. It binds nobody: a change that is simpler or
faster changes or drops the row with the code. For porting more of the source, `<academy>/general/modernization/porting.md`
helps ("Skills" says where the academy is); the source's bugs go in the "Found in the source" table of `docs/GOTCHAS.md`.

# Docs

`docs/` is flat (index: `docs/README.md`). Read what covers your change before an architectural change, and update it in
the same change as the code or decision.

- `ARCHITECTURE.md`: as built, now. No history.
- `QA.md`: the design decisions that hold now, each with its reason and who decided. A replaced one is removed and
  listed under "Retired decisions" in `CHANGELOG.md`; ids are never reused.
- `GOTCHAS.md`: errors and surprises, each with the invariant that prevents it. Add one for every crash or hang fixed.
- `KERNEL_BUG.md`: the report of a bug in the kernel, for its developers. When it is sent or fixed, say so at its top.
- `TODO.md`: pending work, one item per line with what it waits on. Remove an item in the change that finishes it.
- `CHANGELOG.md`: the only history, newest first. An entry is written before a tag is created, in the same commit.
- `PORTING.md`, `PARITY.md`: see "The source is a reference". `NOTES.md`: only what fits none of the above.
- Repository organisation (layout, tooling) is recorded here, not in `QA.md`.
- `README.md`: for users. What changes for them (a setting, an option, a hook, a method, an error) is changed there too. Its examples use `adaptif-gatotkaca-iouring` alone, which
  compiles them as doctests. Each `gatotkaca-iouring-*` crate has a `README.md` of its own for its crates.io page, which
  says what it holds and points to the one library; its examples use `adaptif-gatotkaca-iouring` alone too and are compiled
  as doctests of it.
- A new or renamed document is updated in this section, "Troubleshooting" and `docs/README.md`.
- Say what was run: "builds", "type-checks" and "passes its tests" are different claims. A performance claim gives its
  numbers and how they were measured.

## Plans

Work gets a plan when it needs a user decision, changes a public interface or has more than one phase. It goes in
`temporary_planning/<topic>.md` (untracked), with: `Status:`; `## Decisions (user Q&A, <date>)` in the user's words;
`## Decided here`; `## What the code shows`; `## Design`; `## Phases` (each verifiable, tests named, ending with the
gate); `## Risks`; `## Changes to this plan`. A plan with user decisions is shown and waits for the go. A decision that
outlives the work moves to `docs/QA.md`, naming the plan by file name.

# Troubleshooting

| Problem | Read |
|---|---|
| A crash, hang or surprise | `docs/GOTCHAS.md` |
| What the source does, or what was taken over | `docs/PARITY.md`, then `../monoio-gatotkaca-zc` (its `AGENTS.md` and `docs/`) |
| What is pending | `docs/TODO.md` |
| A decision that is unclear or changed | `docs/QA.md`, a porting rule in `docs/PORTING.md`; a retired one in `docs/CHANGELOG.md` |

# Layout

Each crate's files, dependencies and rules are in its own `AGENTS.md`; the root package, `adaptif-gatotkaca-iouring`, is described below. What each
file holds: `docs/ARCHITECTURE.md`.

| Crate | Holds |
|---|---|
| `crates/gatotkaca-iouring-contracts/` | what crosses crates: traits and plain data |
| `crates/gatotkaca-iouring-core/` | the ring, the operation hooks, `fs`, `net` and `advanced` |
| `crates/gatotkaca-iouring-scheduler/` | when the ring is driven, the queue of work, `Extension`, and the `timers` module (`sleep`, `timeout`, `GlobalTimer`) |
| `crates/gatotkaca-iouring-streams/` | the sockets (`net`) and the file (`fs`) of the standard library; files and sockets as streams of chunks in `BytesMut`: multishot, a pool of buffers; the buffers of `bytes` |
| `src/` (root package `adaptif-gatotkaca-iouring`) | the one library users depend on: each crate above as a module behind a feature, and no code of its own |

- Every crate name starts with `gatotkaca-iouring-` (`docs/QA.md` Q64), but that of the one library, which is the user's. A new crate becomes a feature
  and a module of `adaptif-gatotkaca-iouring` in the same change (Q60), and a line in its table. It goes in `crates/gatotkaca-iouring-<what>/`, takes its
  versions and lints from the root `Cargo.toml`, and gets an `AGENTS.md` with a `CLAUDE.md` beside it that holds only
  `@AGENTS.md`.
- A crate that needs a feature of `gatotkaca-iouring-core` gets a line of its own in `just check`: the workspace build hides a
  missing one. For the same reason `just check` builds `adaptif-gatotkaca-iouring` with each feature alone.
- The helpers of the tests on a real ring are once, in `crates/gatotkaca-iouring-core/tests/common/`; other crates include them by
  path.
- The tests of a file share one ring (the user's rule): a test runs in `on_ring`. It builds its own only if it is about building or
  dropping one, about settings, an extension or the number of slots, or drives a `Ring` without the scheduler.
- Which hooks of `gatotkaca-iouring-core` exist depends on the kernel of this machine (`docs/QA.md` Q33): `GK_RING_KERNEL=6.13 just test` builds
  as for that one.
- `docs/`: see "Docs". `temporary_planning/`: work plans, untracked.
- `Justfile`: every recipe. `scripts/format_hook.sh`: the one-file formatter behind `just format-file`.
  `scripts/check_unwrap.sh`, `scripts/check_option.sh`: the checks of the no-unwrap and the no-`Option` rule. `scripts/check_tests_gated.sh`: that of
  tests that stay out of a library build.
- `Cargo.toml`: the root package, members, dependency versions, lint levels. `clippy.toml`: the functions no library may call. `rustfmt.toml`, `rust-toolchain.toml`, `.editorconfig`: format and toolchain.

# The one library (`adaptif-gatotkaca-iouring`)

It is the root package: `Cargo.toml`, `src/lib.rs` and `tests/paths.rs` at the root, and the root `README.md` as its crates.io page. Decision: `docs/QA.md` Q60.

## What it is
The one library that users depend on, and the one that goes to crates.io under this name. It has no code of its own: each Cargo feature
brings a `gatotkaca-iouring-*` crate in, and `src/lib.rs` names it as a module. The `timers` feature is the `timers` module of `gatotkaca-iouring-scheduler`; it turns on `scheduler`. The only code here is `with_target!`.

## Rules
- **Every gate of the modules is in `src/lib.rs`**, one `#[cfg(feature = "…")]` for each module, and nowhere else (the user's rule). The crates behind it
  are gated by being optional dependencies; only `gatotkaca-iouring-core` has features of its own (`fs`, `net`), which the features of the same name here turn on.
  The README doctest structs in `src/readme.rs` carry their own `#[cfg(all(doctest, ...))]`.
- **A feature lists every feature whose module its interface names**, so that any single feature builds alone. `just check` builds each one
  alone and with none, and fails if the list of features in `Cargo.toml` and in the `Justfile` differ in number.
- **Everything is on by default** (the user's decision): the README works as written. A new feature is added to `default`.
- **A new crate of the workspace** gets a feature, a line in `src/lib.rs`, in the table at its top and in that of the README, a name in
  `tests/paths.rs`, and its place in the loop of `just check`. A new module that a feature names is re-exported in `src/lib.rs` the same way.
- **No logic here.** What is more than a re-export belongs in the crate it is about.
- `bytes` and `io_uring` are re-exported, because their types are in the interface: one who depends on this crate alone names them through it.
  `gatotkaca-iouring-core` itself still re-exports nothing (Q52).
- `with_target!` is written out again here, because the one of `gatotkaca-iouring-core` names `gatotkaca_iouring_contracts` and `io_uring` as crates of its
  caller. A change to one is made to both; `tests/paths.rs` builds an entry with this one.

## Publishing
The user's decision each time. crates.io takes no dependency by path alone, so the `gatotkaca-iouring-*` crates are published too, under their own names
and with the version the root `Cargo.toml` names: `cargo publish --workspace` sends them in the order of their dependencies, the root package last.
- All crates have one version. A release raises it in the root `Cargo.toml`, twice: for the workspace, and for each `gatotkaca-iouring-*` dependency.
- A dev-dependency on a crate of ours is by path alone, without a version: cargo leaves it out of what is published. With a version,
  `gatotkaca-iouring-core` would need `gatotkaca-iouring-scheduler` on crates.io, which needs `gatotkaca-iouring-core`.
- `LICENSE-*` and `NOTICE` at the root are the repository's, and go into the root package as files. In each `gatotkaca-iouring-*` crate they are links to
  those, and go into its package too. `AGENTS.md` and `CLAUDE.md` do not; the root package's `exclude` keeps the repository's own files out.
- `README.md` in each crate is its page on crates.io and goes into its package; the one of this library is the root `README.md`.
- `cargo publish --workspace --dry-run` first. What is published cannot be taken back, only yanked.

## Tests
- `tests/paths.rs` names one thing of each module, and no other crate.
- The examples of the READMEs (the root one and those of each `gatotkaca-iouring-*` crate) are the doctests of this crate, with all features.

# Commands (`just`)

| Task | Command |
|---|---|
| List the recipes | `just --list` |
| Format one file | `just format-file <file.rs>` |
| Format everything | `just fmt` |
| Format check and lint (writes nothing) | `just check` |
| Every test, watched | `just test` |
| The tests a filter selects | `just test-watch <filter>` |
| Miri (in the gate), loom (not in it; it fails with "no test ran" until such tests exist) | `just miri-fast`, `just loom-fast` |
| **Done gate, before declaring work finished** | `just verify` |

Recipes keep their output short on purpose: read the failure, not the log. Run cargo through them, so `sccache`, `mold`
and the gate's flags apply.

# Skills

The gatotkaca skills academy is a separate checkout of guidance pages; nothing from it is copied here. A skill is a page
applied by reading it in the current session. Find the academy with `git config --get gatotkaca.academy` (or
`$GATOTKACA_ACADEMY`); `<academy>/scripts/guide.sh skills .` prints which page fits which kind of change, and
`<academy>/scripts/router.sh <words>` finds pages and sections. Read the least: the code reviewer on every change and the
one lens that matches it (the general page with the `rust/` page at the same path). Hardening or bug-hunting rounds
follow `<academy>/general/review/hardening-rounds.md`, in the areas of "Bug hunting" below. This file decides the rules; a page never outranks it.

# Bug hunting

Every bug hunt covers all of these areas (the user's rule), in `gatotkaca-iouring-core` and `gatotkaca-iouring-scheduler` unless the request names another
scope. The second half are the places where a hunt found bugs before: they are looked at again each time, and a hunt that finds a bug in
a new place adds it here. Causes and invariants: `docs/GOTCHAS.md`.

| Area | Ask |
|---|---|
| **Cancellation** | Does what was cancelled or dropped really end, at every moment: before the submit, in flight, done but not reaped, during shutdown? Is it cancelled once and never something newer (an id used again)? |
| **Use after free** | Can the kernel still use memory or a file that is freed: buffers, paths, addresses, times, owners, registered memory? After a drop, a panic, a timeout, a closed ring? |
| **Wakeups** | Can a sleep begin while there is work, a completion or a task to wake? Is a waker lost when it is replaced, panics, or uses the ring itself? Do messages from other threads arrive? |
| **Common io_uring bugs** | A full submission or completion queue, overflow; `EINTR`, `EAGAIN`, `EBUSY`, a submit that took only a part; the last completion of multishot (`F_MORE`) and zero-copy operations (the notification); a split chain; a descriptor in a result that nobody takes; short transfers; `ENOBUFS`; `SqPoll`, which reads entries at any time |
| Found: between two entries of a chain | A cancel finds nothing there, and the next entry begins. Hard links go on even after a cancel that worked. |
| Found: no room in the queue | What is passed over when a cancel, a submit or a start finds none? |
| Found: hooks of an extension | What changes in a hook after `park` has looked: work, free slots, the line, what is to be cancelled? |
| Found: a shutdown that gives up or panics | Who is never woken? What is freed although it is in flight, and what the slots do not know of, such as memory of the extension? |
| Found: `SqPoll` | An entry taken before what it needs is published; completions that are there before there is room. |
| Found: the end behind much data | Does a stream end if the peer sends many full buffers and closes at once, on every ring? What does the kernel count over the life of an entry? |
| Found: time limits | From when does a limit count if there is no slot yet? Is one kept that the socket had before, or got from its listener? Does a timer fire while its waker is exchanged, or the kernel's while it is changed? |
| Found: told, but not taken | What does the scheduler believe the kernel knows although it refused the submit, stopped at another entry, or never came to it? How late is a timer then, and not only: is it lost? |
| Found: a sleep for several completions | Does one timer, one time limit or one cancel end a sleep that waits for more (`Wait`)? |
| Found: a multishot entry between two results | Is it found there by a cancel? What does each answer to one say (`ENOENT`, `EALREADY`)? Does the test ask only once, or does it hide a miss by asking again? |
| Found: what an entry took ahead | Who else would the kernel have told: `take_error`, `into_std`, a task that is gone? Does a call that begins after the ring was closed end? |
| Found: a slot kept without a need | Who holds a slot while no task waits for it? With as many of them as slots, does everybody else go on? Also what is done, but not polled: after a future was given up, and what is started ahead. |
| Found: one state for several | Does one clock, flag or list stand for many (`cancel_retry`)? Does the second have to wait for the first? |
| Found: a panic in a hook between two steps | What was taken off a list, and not done yet? What was only to be noted after the call? |
| Found: a call with nothing in it | No room, no bytes, no address: does it end as the standard library does, or wait? |
| Found: the kernel tries again | What is left of a request that had to wait: its data, its place in the buffer? Compare the contents, not only the count. |
| Found: what only leaves by being asked for | Does a list shrink when what it names ended, or only when it is looked at? With every setting, also one that never looks (`cancel_retry` at `Duration::MAX`)? Count the bytes over many times (`tests/memory.rs`). |
| Found: kept from the call before | What does a call find that the last one left: an operation in flight, a waker? Does it end if the ring was closed meanwhile, and is the task of a call that was given up let go? |

- The method is `<academy>/general/review/hardening-rounds.md` ("Skills"): rounds, each with another way of looking, until one finds nothing.
- A suspicion is a bug only with a test that fails for it, and that ends by itself if the bug makes it hang. Fix the cause, then read the
  fix as new code: the next round hunts it too.
- `tests/memory.rs` of the scheduler and of the streams do each way of giving something up many times and count what is left: a new way gets a test there.
- `tests/storm.rs` and `tests/timer_storm.rs` of the scheduler, `tests/net_storm.rs` and `every_connection` in `tests/accept.rs` and `every_message` in `tests/udp.rs` and `whoever_waits` in `tests/idle.rs` of the streams, and `many_threads` of the timers run at length (their `AGENTS.md` have the commands), and learn to do what the hunt found missing in them.
- Plant faults in the changed lines, to see that a test notices each. Rebuild for each one: a copy that keeps the old file times is not
  compiled again, and the results are those of the fault before.
- Each bug gets a line in `docs/GOTCHAS.md`. The report says what was not looked at, and what was found and not fixed.

# Tools on this machine

`rg` and `fd` to search; a line range instead of a whole file; `jq`/`yq` for one field; `git --no-pager diff --stat`
before a diff; `just` for every workflow; `shellcheck` and `shfmt` (`just check-shell`) for shell scripts.

# Formatting and lint

- After editing a `.rs` file, run `just format-file <file>`; do not hand-format. After other edits, `just fmt`.
  Formatting is not automatic. Shell is formatted with `shfmt -i 4 -ci` (`just fmt-shell`).
- `*.md`, `*.toml` and `Justfile` are written by hand.
- A rule is changed in its configuration file, with the reason as a comment there. A lint silenced on one line carries a
  comment saying why.

# Rules

- The core contains no scheduling (`docs/QA.md` Q19, the user's rule). Code that keeps things to do later, or decides
  when to enter the kernel, how long to sleep or in which order to run work, goes in `gatotkaca-iouring-scheduler`. Where the core
  has to hand something on, it does so through a trait of `gatotkaca-iouring-contracts`. `just check` refuses a `VecDeque` in the
  core.
- The core retries nothing (Q26, the user's rule). It is the bridge between the kernel and its user: it submits and reaps when
  told, once, and reports what the kernel answered. Trying again, making room in a full queue and passing over an error such as
  `EINTR` go in `gatotkaca-iouring-scheduler`. `just check` refuses `loop` and `while` in the core.
- What crosses crates goes in `gatotkaca-iouring-contracts`, which has no dependencies of any kind (Q20, the user's rule). `just
  check` refuses one.
- No hard-coded choices (Q21, the user's rule). A size, a time, a limit, a number of tries or a flag that could sensibly be
  another is a field of `GkRingBuilder`, with its default there only and a test in `gatotkaca-iouring-scheduler/tests/settings.rs`.
  A constant stays in the code if another value would be wrong, and its comment says why.
- A dependency has a minimum version and no upper limit, `>=` (Q57, the user's rule), and `libc` is always a stable one: `just check` refuses another. Code that needs a
  newer version raises the minimum. Whether an older one does: `cargo update -p <crate> --precise <version>` in a copy, and the tests.
- An error that the crates make themselves is a variant of `RingError` in `gatotkaca-iouring-contracts/src/errors/`, for all crates (Q29,
  the user's rule). It becomes an `io::Error` without the heap, and only where it is handed to the caller: inside, a function
  returns `RingError`. What is only known when it happens stays as it comes: the errno of the kernel, `last_os_error`. `just
  check` refuses `io::Error::new` and `other` elsewhere.
- **Hard rule: no unwrap** (Q23, Q24, the user's rule). No `unwrap()` and no `expect()`, anywhere: library, tests, examples. Nor
  `unwrap_err`, `expect_err` or `unwrap_unchecked`. A comment does not make one acceptable. A failure is handled with conditional logic: `match`, `if let`, `let ... else`, or `?` to hand it
  to the caller. `just check` refuses them; do not silence it.
  - Library code does not put `panic!`, `unreachable!`, `todo!` or `assert!` in their place. Return a `Result`, whose error
    hands back what the caller gave (a buffer, a handle), or shape the types so that the case cannot arise. A `const`
    assertion is fine: it fails the build. Do not swallow an error to satisfy the rule.
  - A test returns `Test` (`tests/common/`), so that `?` notes the line. `assert!`, and `panic!` in a `let ... else`, stay the
    way a test says what is wrong.
  - Every other call with `unwrap` in its name (`Rc::try_unwrap`, `Arc::try_unwrap`, `unwrap_or`, `unwrap_or_else`,
    `unwrap_or_default`) never panics, and is used only with a comment directly above it, in tests too: `// UNWRAP: <why>`,
    which says what happens when there is no value. `just check` (`scripts/check_unwrap.sh`) refuses one without it.
- **Hard rule: no `std::thread::sleep`** (Q38, the user's rule). In no crate, for no reason and no time, however short: only tests may.
  Nor its kin: `thread::park`, `thread::park_timeout`, `libc::nanosleep` and the like. A thread that sleeps there does not wake when a
  completion arrives, from the network or anywhere.
  - Wait in the kernel, on the ring, where a completion ends the wait: `Scheduler::park_timeout`, `Ring::submit_and_wait`, or
    `Ring::wait` if the queued entries were just refused. A pause after an error is such a wait too.
  - The one thread that waits elsewhere is that of `GlobalTimer`, which has no ring (Q47).
  - `just check` refuses them through `clippy.toml`, whatever name they are imported by. Do not silence it. A crate with a `clippy.toml`
    of its own repeats the list: clippy reads only the nearest one.
- **Breaking changes are fine** (Q38, the user's rule). Nobody depends on these crates yet: change or remove an interface when that is
  better, without a deprecated copy, and say so in the changelog.
- **No `Option` in the ring core, unless it is a must** (Q25, the user's rule). It holds for the libraries `gatotkaca-iouring-contracts`,
  `gatotkaca-iouring-core` and `gatotkaca-iouring-scheduler`: for fields, parameters and return types.
  - A setting has a concrete default in `GkRingBuilder`, which a setter only changes. A parameter takes a value that says it
    all: `Duration::MAX` is no limit.
  - What can be missing is a state with a name: a variant of an enum that says what is the case instead.
  - It is a must if there is truly nothing and no value or state says so better. Then a comment is directly above it:
    `// OPTION: <why>`. `just check` (`scripts/check_option.sh`) refuses one without it.
  - Free: what the standard library returns, matched where it arrives, and tests.
- **No test is compiled into a library** (the user's rule): who depends on these crates builds only what runs, so that it builds fast.
  - In `src/`, tests and all that only they use are in one module `tests` at the end of the file, with `#[cfg(test)]` directly above. No
    `#[test]` and no `#[cfg(test)]` anywhere else, and no public item that exists for a test: a test uses what a user could.
  - What a test needs from another crate is a dev-dependency. A new crate among the dependencies is asked for first (Q8), and named in
    the script.
  - `just check` (`scripts/check_tests_gated.sh`) refuses the first, and a crate in the build of `adaptif-gatotkaca-iouring` that it does not know.
- **Hard rule: `lib.rs` and `mod.rs` are index only** (the user's rule). No code lives in a `lib.rs` or a `mod.rs`: each holds the
  module's documentation, its `mod` declarations, attributes, the `macro_rules!` definitions (macros are allowed there), and the
  `use`/`pub use` lines that name what the module makes public or that its files reach through `super`/`crate`. Every function,
  type, constant, test and other item goes in a file of its own beside it, one part per file. It holds for every `lib.rs` and
  `mod.rs`, in the crates and in their tests; the tests of a `lib.rs` or `mod.rs` are a `tests.rs` beside it, declared by
  `#[cfg(test)] mod tests;`.
- Run `just verify` before saying work is done, and report its real result.
- Commit each phase whose gate is green, without waiting to be asked, so a finished phase is not lost. Tag and push only
  when asked. Before a tag, add its `docs/CHANGELOG.md` entry and commit it.
- Close each phase before starting the next: merge its branch locally, remove its worktree and branch and what its checks
  left behind (`just clean-leftovers`), and check free space. A red gate or a conflict stops the phase and is reported.
- A phase that changed `unsafe` or lock-free code adds miri or loom tests for it, runs the full tier (`just miri-full`,
  `just loom-full`) before commit, and adds the fast tier to `verify` the first time.
- Source code copied from `monoio-gatotkaca-zc` keeps its licence: bring its `LICENSE-*` and `NOTICE` in the same change.
