# AGENTS.md: `gatotkaca-iouring-contracts`

Scope: `crates/gatotkaca-iouring-contracts/`. The root `AGENTS.md` applies as well; this file adds what is particular to this crate.
Decisions: `docs/QA.md` Q20, Q21, Q23, Q25, Q29, Q46, Q52 and Q53.

## What the crate is
The interfaces between the gatotkaca-iouring crates: traits, and the plain data that goes through them. One module per subject, which is a directory:
`mod.rs` says what it is about and names what is public, and each file beside it holds one part and is private. The modules: `buf`
(buffers, `result.rs` the `BufResult` type, `tests.rs` their unit tests), `target` (how an operation names its file), `completion` (what the kernel answered, and who is told), `work` (what
completions leave to do, and where the ring puts it), `errors` (`RingError`, why a ring refuses something), `socket` (`SocketOptions`), `builder` (`GkRingBuilder`, every setting and its default).

## Dependencies
None, of any kind: not even a dev-dependency or another crate of this workspace. `just check` refuses one.

## Rules
- A trait or a plain data type that a second crate implements, calls or passes on goes here. Every crate imports it
  from here, and `gatotkaca-iouring-core` re-exports none (Q52).
- No implementation goes here: no state, no I/O, no decision. The buffers of the standard library are the exception, because
  only the crate of a trait may implement it for them. So is `socket`, by the user's word (Q53): `SocketOptions::apply` calls `setsockopt(2)`.
- A socket option is a line in the table of its file (`socket/general.rs`, `ip.rs`, `tcp.rs`, `udp.rs`, `unix.rs`): what it does, its level, name and
  number, and how its value is written (`value.rs`). It is named as in `socket2`, if that has it. A value that the kernel would read as another, such
  as a name that it cuts or a number that becomes negative, is `Value::Invalid`. The one `unsafe` call is in `sys.rs`; no value holds a pointer.
- `GkRingBuilder` is the one place for a default, and each is a concrete value, never `None` (Q25). A new setting gets a public field that documents what it does, its default and
  its limits, a setter, and a test in `gatotkaca-iouring-scheduler/tests/settings.rs`. It is data: whoever reads it checks the values and
  returns an error for a wrong one.
- A new error is a variant of `RingError`. If a running program can meet it, it converts to a constant (an `ErrorKind` or an errno,
  no text), and the documentation of the function says when it comes. Only what building a ring meets keeps a text.
- A type that needs `io-uring` in its definition stays in `gatotkaca-iouring-core` (`Operation`, `with_target!`). So does one whose private
  fields guard something, such as `Token`.
- A change here changes every crate: `just verify` builds them all.
- An `unsafe trait` states what an implementor must promise, under `# Safety`. A safe trait must not be able to cause undefined
  behaviour, whatever its implementation does.

## Tests
In the module they test, and run by miri (`just miri-fast buf`): `buf` holds the pointer arithmetic of the buffers.
Each socket option is read back from the kernel, by the numbers of `libc`, in `gatotkaca-iouring-streams/tests/socket_options.rs`: here there is no
`libc`. Those that need a right are only seen to be refused, unless it runs as root of a namespace: `unshare -rn sh -c 'ip link set lo up; cargo test
--offline -p gatotkaca-iouring-streams --test socket_options'`.
