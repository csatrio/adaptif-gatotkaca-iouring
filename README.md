# adaptif-gatotkaca-iouring

A small io_uring core for Rust: one ring, one thread, no executor. Files and sockets plug into it as modules, and other
crates plug in more. Linux 6.13 or newer. Ported from the driver of `monoio-gatotkaca-zc`.

`crates/gk-ring-core`:

- `ring`: drive it with `submit` and `park`; add operations with the `Operation` trait; hooks for multishot, zero-copy,
  registered buffers and files, linked chains, messages between rings and wakes from other threads.
- `fs` (feature, on by default): open, read, write, fsync, statx.
- `net` (feature, on by default): recv, send, accept, connect.

`crates/gk-ring-bytes`: send a `Bytes` and receive into a `BytesMut`, without a copy.

`crates/gk-ring-utils`: what the others share. `GkRingArc` is an `Arc` that keeps its count inside the value and has no
weak pointers.

```toml
[dependencies]
gk-ring-core = { path = "../adaptif-gatotkaca-iouring/crates/gk-ring-core" }
gk-ring-bytes = { path = "../adaptif-gatotkaca-iouring/crates/gk-ring-bytes" }
bytes = "1"
```

```rust
let ring = Ring::new(1024)?;
let file = fs::open(&ring, "data.bin", &fs::OpenOptions::new().read(true)).await?;
let (result, buf) = fs::read_at(&ring, &file, Vec::with_capacity(4096), 0).await;
```

A whole program, with the loop that drives the ring, is at the top of `crates/gk-ring-core/src/lib.rs`.

Developing it: [AGENTS.md](AGENTS.md). Documents: [docs/README.md](docs/README.md). Licence: MIT or Apache-2.0; see
[NOTICE](NOTICE) for the projects it derives from.
