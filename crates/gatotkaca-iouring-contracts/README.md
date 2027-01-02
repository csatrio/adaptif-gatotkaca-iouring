# gatotkaca-iouring-contracts

The interfaces shared by the `gatotkaca-iouring-*` crates: buffer traits, ring settings, completions, work queues, socket
options, file targets and errors. It uses only the standard library and has no dependencies of any kind.

This crate backs the `contracts` feature of [`adaptif-gatotkaca-iouring`](https://crates.io/crates/adaptif-gatotkaca-iouring),
on by default, where it is the module `contracts`. Most programs depend on that one library. Depend on this crate directly
when you write a scheduler, an operation or a buffer implementation against the traits it defines.

## Install

Through the one library:

```toml
[dependencies]
adaptif-gatotkaca-iouring = { version = "0.3", default-features = false, features = ["contracts"] }
```

Or directly:

```toml
[dependencies]
gatotkaca-iouring-contracts = "0.3"
```

## What is in it

| Module | Holds |
|---|---|
| `buf` | `IoBuf` and `IoBufMut`, implemented for the standard-library buffers and implementable for your own, with `BufResult` and `Slice` |
| `builder` | `GkRingBuilder`, every setting of a ring with its default, and `SqPoll`, `IoPoll` and `TaskRun` |
| `completion` | `Completion` and `Completions`: what the kernel answered, and who is told |
| `errors` | `RingError` and the error constants the crates return |
| `socket` | `SocketOptions`, and `Refused` for the option the kernel refused |
| `target` | `Target` and `AsTarget`: how an operation names its file |
| `work` | `WorkQueue`, `Work`, `Wait`, `Steps`, `Idle` and the rest of what completions leave to do |

The crate makes no I/O and keeps no state. Every error that the other crates make themselves is a variant of `RingError`.
Every choice of a size, a time or a limit is a field of `GkRingBuilder`, with one concrete default here and no other place
that decides it.

## Examples

Settings of a ring:

```rust
use std::time::Duration;
use adaptif_gatotkaca_iouring::contracts::builder::GkRingBuilder;

let settings = GkRingBuilder::new()
    .entries(4096)
    .completions(65_536)
    .shutdown_wait(Duration::from_secs(30));
assert_eq!(settings.entries, 4096);
```

Options of a socket:

```rust
use std::io;
use std::net::UdpSocket;
use adaptif_gatotkaca_iouring::contracts::socket::SocketOptions;

fn main() -> io::Result<()> {
    let options = SocketOptions::new().recv_buffer_size(256 * 1024).broadcast(true).ttl_v4(8);
    let socket = UdpSocket::bind("127.0.0.1:0")?;
    options.apply(&socket)?;
    assert!(socket.broadcast()? && socket.ttl()? == 8);
    Ok(())
}
```

When this crate is used directly, the same items are at its root: for example
`gatotkaca_iouring_contracts::builder::GkRingBuilder`.

## Requirements

Part of the workspace behind `adaptif-gatotkaca-iouring`, written for Linux 6.13 or newer and built with Rust 1.100.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/csatrio/adaptif-gatotkaca-iouring/blob/main/LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](https://github.com/csatrio/adaptif-gatotkaca-iouring/blob/main/LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option. See the [repository README](https://github.com/csatrio/adaptif-gatotkaca-iouring#readme) for the whole
library.
