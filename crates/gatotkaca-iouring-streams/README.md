# gatotkaca-iouring-streams

The sockets and the file of the standard library on io_uring, files and sockets as streams of chunks in `BytesMut`, and the buffers of
the `bytes` crate for the ring.

This crate backs the `streams` and `bytes` features of [`adaptif-gatotkaca-iouring`](https://crates.io/crates/adaptif-gatotkaca-iouring).
The feature `streams` is the module `streams`; the feature `bytes` brings the `bytes` crate and the module `ring_bytes`.
Without the default feature `io`, the crate builds only `ring_bytes` and needs no ring.

## Install

Through the one library:

```toml
[dependencies]
adaptif-gatotkaca-iouring = { version = "0.3", default-features = false, features = ["streams"] }
```

For only the buffer adapter, without a ring:

```toml
[dependencies]
adaptif-gatotkaca-iouring = { version = "0.3", default-features = false, features = ["bytes"] }
```

Or directly:

```toml
[dependencies]
gatotkaca-iouring-streams = "0.3"
```

## What is in it

| Part | Holds |
|---|---|
| `net` | `TcpListener`, `TcpStream`, `UdpSocket`, `UnixListener`, `UnixStream` and `UnixDatagram`, with the names, results and errors of the standard library; what can wait is `async` and goes through the ring |
| `fs` | `File`, `OpenOptions` and `Metadata`, in the same way: `std::fs::File` whose reads, writes, syncs and locks are `async`; and `FileLock`, a file that is locked while it is held |
| `read_file` | a file with an end as a sequence of `BytesMut` chunks; the next read is under way while a chunk is worked on |
| `Pool` | multishot receives for sockets, pipes and terminals into buffers the kernel picks, with `Receiver` and `Messages` |
| `ring_bytes` | `IoBuf` and `IoBufMut` for `bytes::Bytes` and `bytes::BytesMut`, and the re-exported `bytes` crate |

Sockets are made with the ring as the first argument (`TcpListener::bind(ring, addr, &SocketOptions::new())`), and `bind` and
`connect` take [`SocketOptions`](https://docs.rs/gatotkaca-iouring-contracts/latest/gatotkaca_iouring_contracts/socket/struct.SocketOptions.html)
last. They set the options before binding or connecting. Time limits are kept by the ring (`set_read_timeout`,
`set_write_timeout`), and dropping a call of `next` of a stream loses nothing. A chunk of a pool is lent: to keep its bytes,
take them out with `split` or `std::mem::take`.

## Examples

Sockets as in the standard library:

```rust
use std::io;
use adaptif_gatotkaca_iouring::{
    contracts::socket::SocketOptions,
    ring::Handle,
    streams::net::{TcpListener, TcpStream},
};

async fn hello(ring: &Handle) -> io::Result<Vec<u8>> {
    let listener = TcpListener::bind(ring, "127.0.0.1:0", &SocketOptions::new())?;
    let client = TcpStream::connect(ring, listener.local_addr()?, &SocketOptions::new().tcp_nodelay(true)).await?;
    let (server, _address) = listener.accept().await?;
    client.write_all("hello").await.0?;
    let (count, buf) = server.read(Vec::with_capacity(4096)).await;
    assert_eq!(count?, buf.len());
    Ok(buf)
}
```

A file as chunks, as one task:

```rust
use std::io;
use adaptif_gatotkaca_iouring::{
    ring::Handle,
    streams::{fs::File, read_file},
};

async fn count_lines(ring: &Handle, path: &str) -> io::Result<usize> {
    let file = File::open(ring, path).await?;
    let mut lines = 0;
    read_file(ring, &file, ..)
        .for_each(async |chunk| {
            lines += chunk.iter().filter(|&&byte| byte == b'\n').count();
            io::Result::Ok(())
        })
        .await?;
    Ok(lines)
}
```

A UDP server with one multishot entry for all messages:

```rust
use std::io;
use adaptif_gatotkaca_iouring::{
    ring::Handle,
    streams::{Pool, net::UdpSocket},
};

/// Sends every message back to whom it is from.
async fn echo_messages(ring: &Handle, server: UdpSocket) -> io::Result<()> {
    let pool = Pool::new(ring, 0)?;
    pool.recv_from(&server)?
        .for_each(async |message, from| server.send_to(message.split(), from).await.0.map(drop))
        .await
}
```

A file as in the standard library:

```rust
use std::io::{self, SeekFrom};
use adaptif_gatotkaca_iouring::{ring::Handle, streams::fs::File};

async fn replace_end(ring: &Handle, path: &str) -> io::Result<String> {
    let file = File::options().read(true).write(true).open(ring, path).await?;
    file.seek(SeekFrom::End(-4))?;
    file.write_all("done").await.0?;
    file.sync_data().await?;
    file.rewind()?;
    let (result, text) = file.read_to_string(String::new()).await;
    result?;
    Ok(text)
}
```

With `BytesMut` as a buffer, without a copy:

```rust
use adaptif_gatotkaca_iouring::{bytes::BytesMut, contracts::buf::IoBufMut};

// To receive behind what a buffer holds already, hand in the rest of its room.
let mut buf = BytesMut::from("half a mess");
buf.reserve(4096);
let rest = buf.into_spare(); // give this to `recv` or `read`
let buf = rest.into_inner();
assert_eq!(buf, "half a mess");
```

## Requirements

Linux 6.13 or newer and Rust 1.100. See the
[repository README](https://github.com/csatrio/adaptif-gatotkaca-iouring#readme) for the whole library, including the list of
what differs from the standard library and the options of a ring.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/csatrio/adaptif-gatotkaca-iouring/blob/main/LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](https://github.com/csatrio/adaptif-gatotkaca-iouring/blob/main/LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.
