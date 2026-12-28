# QA: the decision log

Each entry is a decision with its reason, added when it is made. A changed decision gets a new entry; the old one moves to
"Retired decisions" in [CHANGELOG.md](CHANGELOG.md). Ids are never reused.

| Id | Date | Decision | Why | Who |
|---|---|---|---|---|
| Q2 | 2026-12-28 | The ring core has a public operation trait. `fs` and `net` are separate modules that plug in through it, and other crates can add operations. | A simpler, modular architecture; the source's core never needed to know the kind of an operation. | user |
| Q3 | 2026-12-28 | The ring provides basic operations only. For advanced capability it provides the hooks: multishot with provided buffers, zero-copy send, registered buffers and files, linked chains and link timeouts, waking from another thread, cached readiness. Later crates build those on top. | "you only provide the plumbing, and ring provide basic ops only" | user |
| Q4 | 2026-12-28 | `fs` and `net` hold operations on a shared fd (read, write, open, fsync, statx; recv, send, accept, connect; close). No `File` or `TcpStream` types. | Smallest useful layer. | user |
| Q5 | 2026-12-28 | No executor. The ring has submit, park and park with a timeout, and its futures use standard wakers. | Any executor can drive it; it drops the source's ties to its own scheduler. | user |
| Q7 | 2026-12-28 | Linux 6.13 or newer. | Removes the fallback code for older kernels. | user |
| Q8 | 2026-12-28 | The standard library first. The dependencies are `io-uring` (latest) and `libc`; any other is asked for first. | `io-uring` already brings `libc` and has its types in its public interface. | user |
| Q9 | 2026-12-28 | Functions take the ring as an argument; there is no thread-local current ring. | No hidden global state. | user |
| Q10 | 2026-12-28 | Dropping the last handle of a file closes it at once with `close(2)`; an explicit asynchronous close goes through the ring and reports its error. | A close queued on the ring waits until the ring next runs. | user |
| Q11 | 2026-12-28 | Send always sets `MSG_NOSIGNAL`, open always `O_CLOEXEC`, accept always `SOCK_CLOEXEC`. | As Rust's standard library does. An agreed deviation from the plain io_uring operation. | user |
| Q12 | 2026-12-28 | The hooks cover everything the source's driver does beside submit and complete, and an unused one costs nothing: the extension is a type parameter of the ring, called statically. | "ensure the hook is not too narrow, consider the shape of the old architecture [...] and ensure the hook as zero cost as possible" | user |
| Q13 | 2026-12-28 | The buffer traits can be implemented by another crate for the types of a third one, `bytes::BytesMut` above all: they have a parameter for a type of the implementing crate. This crate does not depend on `bytes`; what plugs it in uses `bytes = "1"`, so that all share one version. | "make the traits able to be plugged in into 'impl trait for bytes::BytesMut', so we didn't got tied to bytes". Without the parameter Rust forbids such an implementation. | user |
| Q15 | 2026-12-28 | The repository is a Cargo workspace, and the name of every crate in it starts with `gk-`. `gk-ring-core` holds the ring with `fs` and `net` as Cargo features, and every other crate depends on it. `gk-ring-bytes` is the shared adapter for `bytes` (Q13). All are libraries. | "turn this repository into a workspace, with multiple crates. our code will be a crate named ring-core, and the rest of the crate will depend on it. and make the shared adapter"; "add prefix gk- for each and every crate. that will solve naming problem": `ring_core` is taken on crates.io. | user |
