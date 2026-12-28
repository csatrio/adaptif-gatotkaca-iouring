# adaptif-gatotkaca-iouring

A small io_uring core for Rust: one ring, one thread, no executor. Files and sockets plug into it as modules, and other
crates plug in more. Linux 6.13 or newer. Ported from the driver of `monoio-gatotkaca-zc`.

`crates/gk-ring-core`:

- `ring`: add operations with the `Operation` trait; hooks for multishot, zero-copy, registered buffers and files, linked
  chains, messages between rings, and for a scheduler.
- `fs` (feature, on by default): open, read, write, fsync, statx.
- `net` (feature, on by default): recv, send, accept, connect.

`crates/gk-ring-scheduler`: drives a ring with `submit` and `park`; an `Extension` adds wakes from other threads, or another
way to wait.

`crates/gk-ring-contracts`: the interfaces between these crates, without dependencies: implement them to plug in buffers, files
or a scheduler of your own.

`crates/gk-ring-bytes`: send a `Bytes` and receive into a `BytesMut`, without a copy.

`crates/gk-ring-streams`: files, sockets and pipes as chunks in `BytesMut`, one by one or handed to a handler that runs as a task. One
multishot entry receives all that comes on a socket.

`crates/gk-ring-utils`: what the others share. `GkRingArc` is an `Arc` that keeps its count inside the value and has no
weak pointers.

```toml
[dependencies]
gk-ring-core = { path = "../adaptif-gatotkaca-iouring/crates/gk-ring-core" }
gk-ring-scheduler = { path = "../adaptif-gatotkaca-iouring/crates/gk-ring-scheduler" }
gk-ring-bytes = { path = "../adaptif-gatotkaca-iouring/crates/gk-ring-bytes" }
gk-ring-streams = { path = "../adaptif-gatotkaca-iouring/crates/gk-ring-streams" }
bytes = "1"
```

```rust
let ring = Scheduler::new(1024)?;
let file = fs::open(&ring, "data.bin", &fs::OpenOptions::new().read(true)).await?;
let (result, buf) = fs::read_at(&ring, &file, Vec::with_capacity(4096), 0).await;
```

Every size, time and limit is a setting, with a default (`GkRingBuilder` documents them), and one builder can make many rings:

```rust
let settings = GkRingBuilder::new().entries(4096).completions(65_536).shutdown_wait(Duration::from_secs(30));
let ring = Scheduler::build(&settings, ())?;
```

A whole program, with the loop that drives the ring, is at the top of `crates/gk-ring-scheduler/src/lib.rs`.

Developing it: [AGENTS.md](AGENTS.md). Documents: [docs/README.md](docs/README.md). Licence: MIT or Apache-2.0; see
[NOTICE](NOTICE) for the projects it derives from.
