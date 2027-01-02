# adaptif-gatotkaca-iouring

io_uring for Rust, in one crate whose parts are features: one ring, one thread, no hidden runtime. Start file and network operations as futures, receive
straight into `BytesMut` without a copy, and use the advanced features of the kernel (multishot, buffer rings, zero-copy, `SQPOLL`) where
you need them.

- **Safe to cancel.** An operation owns its buffer and its file until the kernel is done with them, also if you drop its future.
- **Thin.** A 64-byte receive as a future takes about 5 % longer than with the bare `io-uring` crate ([Measurements](#measurements)).
- **Any executor.** The futures use standard wakers. You bring the loop that polls the tasks; the ring tells you when to sleep.
- **Sockets and files as in std.** TCP, UDP, Unix and `File`, with the same names, results and errors, and nearly 60 options of sockets to set.
- **Everything is a setting** with a default, and what you do not use costs nothing.

Needs **Linux 6.13** or newer; two of the [advanced hooks](#advanced-features) need a newer one. Built with Rust 1.100. The interfaces can still change.

**Contents:** [Features](#features) · [Install](#install) · [Quick start](#quick-start) · [Files](#files) · [Sockets](#sockets) ·
[Buffers](#buffers) · [Streams](#streams-of-chunks) · [Timers](#timers) · [Driving the ring](#driving-the-ring) · [Settings](#settings) ·
[Extensions](#extensions) · [Advanced features](#advanced-features) · [Cancelling and errors](#cancelling-and-errors) ·
[Measurements](#measurements) · [Good to know](#good-to-know) · [Development](#development) ·
[Credits](#credits) · [License](#license)

## Features

One crate, `adaptif-gatotkaca-iouring`. Each part is a Cargo feature and a module of the same name, and what you do not ask for is not
compiled. All are on by default.

| Feature | Module | What it is for | Brings in |
|---|---|---|---|
| `ring` | `ring`, `advanced`, `io_uring` | The ring, operations of your own, and the hooks for advanced features | `contracts` |
| `fs` | `fs` | The operations on files | `ring` |
| `net` | `net` | The operations on sockets | `ring` |
| `scheduler` | `scheduler` | Drives the ring: when to enter the kernel, how long to sleep, trying again, shutting down. Leave it out only if you write your own | `ring` |
| `streams` | `streams` | The sockets and the file of the standard library (`streams::net`, `streams::fs`); files, sockets and pipes as streams of `BytesMut` chunks, with multishot receives and a pool of buffers | `fs`, `net`, `bytes`, `timers` |
| `bytes` | `bytes`, `ring_bytes` | Lets `Bytes` and `BytesMut` be buffers of the ring. `bytes` is the crate of that name | `contracts` |
| `timers` | `timers` | `sleep` and `timeout`, on the ring's own timers or on a `GlobalTimer` for all threads | `scheduler` |
| `contracts` | `contracts` | The traits, settings, errors and `SocketOptions` that the others share: for the options of sockets, and to plug in your own buffers, files or scheduler | |

```text
your tasks and executor
   │
   ├── streams              sockets and files as in std, chunks from files, sockets and pipes
   ├── fs, net, advanced    operations, and your own
   │
scheduler                   submit, park, extensions
   │
ring  ────────────────────  the kernel
```

The ring only queues entries, hands them to the kernel when told, and takes completions off. Every decision about time and order is the
scheduler's. That is why you can replace either.

All parts but `timers` are crates of their own (`crates/gatotkaca-iouring-*` in the repository, and under the same names on crates.io), which the feature brings in;
`timers` is the module `timers` of the scheduler crate.

## Install

```toml
[dependencies]
adaptif-gatotkaca-iouring = "0.2"
```

Or only what you use, here a ring that is driven, with the operations on sockets:

```toml
[dependencies]
adaptif-gatotkaca-iouring = { version = "0.2", default-features = false, features = ["net", "scheduler"] }
```

`bytes` and `io-uring` come with it, as `adaptif_gatotkaca_iouring::bytes` and `adaptif_gatotkaca_iouring::io_uring`: their types go from your code to
this crate, so both have to use the same version. If you depend on them yourself, ask for a minimum (`bytes = ">=1.9"`, `io-uring = ">=0.7.17"`);
`cargo tree -d` lists a crate that is there twice. `libc` stays with its stable versions (0.2.160 or newer).

The advanced hooks are compiled for the kernel of the machine that builds. For a program that runs elsewhere, name the oldest kernel it
has to run on, such as `GK_RING_KERNEL=6.13`, in the environment or in `.cargo/config.toml`.

## Quick start

A whole program: a tiny executor, and one task that reads a file.

```rust
use std::{
    io,
    pin::pin,
    sync::{Arc, atomic::{AtomicBool, Ordering}},
    task::{Context, Poll, Wake, Waker},
};

use adaptif_gatotkaca_iouring::{
    fs,
    ring::Handle,
    scheduler::Scheduler,
};

/// Says that the task can go on.
struct Ready(AtomicBool);

impl Wake for Ready {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

/// Poll the task when it is woken, else let the ring wait.
fn block_on<T>(ring: &Scheduler, task: impl Future<Output = io::Result<T>>) -> io::Result<T> {
    let mut task = pin!(task);
    let ready = Arc::new(Ready(AtomicBool::new(true)));
    let waker = Waker::from(ready.clone());
    loop {
        if !ready.0.swap(false, Ordering::Acquire) {
            ring.park()?;
        } else if let Poll::Ready(result) = task.as_mut().poll(&mut Context::from_waker(&waker)) {
            return result;
        }
    }
}

async fn first_line(ring: &Handle, path: &str) -> io::Result<String> {
    let file = fs::open(ring, path, &fs::OpenOptions::new().read(true)).await?;
    let (result, buf) = fs::read_at(ring, &file, Vec::with_capacity(4096), 0).await;
    result?;
    Ok(String::from_utf8_lossy(&buf).lines().next().unwrap_or("").to_owned())
}

fn main() -> io::Result<()> {
    let ring = Scheduler::new(1024)?;
    println!("{}", block_on(&ring, first_line(&ring, "Cargo.toml"))?);
    Ok(())
}
```

Two things to notice:

- A `Scheduler` can be passed wherever a `&Handle` is asked for. Tasks keep a `Handle`, which is cheap to clone.
- An operation **takes the buffer and gives it back** with the result: `(io::Result<usize>, buffer)`. The kernel writes to it while your
  task sleeps, so it cannot be borrowed.

## Files

`streams::fs::File` is the file of the standard library: the same names, methods, results and errors as `std::fs::File`, and what can wait is `async`.
Where a file is made the ring comes first.

```rust
use std::io::{self, SeekFrom};

use adaptif_gatotkaca_iouring::{ring::Handle, streams::fs::File};

async fn add_line(ring: &Handle, path: &str) -> io::Result<String> {
    let file = File::options().read(true).append(true).create(true).open(ring, path).await?;
    file.lock().await?;
    file.write_all("one more line\n").await.0?;
    file.sync_all().await?;
    println!("{} bytes, changed {:?}", file.metadata().await?.len(), file.metadata().await?.modified()?);

    file.seek(SeekFrom::Start(0))?;
    let (result, text) = file.read_to_string(String::new()).await;
    result?;
    Ok(text)
}
```

| | Methods |
|---|---|
| make one | `open`, `create`, `create_new`, `options`, `from_std` |
| at its position, with `.await` | `read`, `read_exact`, `read_to_end`, `read_to_string`, `read_vectored`, `write`, `write_all`, `write_vectored` |
| at an offset, with `.await` | `read_at`, `read_exact_at`, `write_at`, `write_all_at` |
| about the file, with `.await` | `metadata`, `set_len`, `sync_all`, `sync_data`, `lock`, `lock_shared` |
| at once | `seek`, `seek_relative`, `rewind`, `stream_position`, `try_lock`, `try_lock_shared`, `unlock`, `set_permissions`, `set_times`, `set_modified`, `try_clone`, `into_std` |

- **The buffer** is handed over and comes back with the result. `read` replaces what was in it; to append, see [Buffers](#buffers).
- **The position is for one call at a time.** For several tasks, or after you dropped a call before it ended, use the methods with an offset.
- **What is called at once is a system call**: io_uring has no operation for it. `set_permissions`, `set_times` and the locks can take long on a network
  file system.
- **`File::options()` is the builder**, with all of `std::fs::OpenOptions`: `read`, `write`, `append`, `truncate`, `create`, `create_new`, `mode` and
  `custom_flags`. It ends with `open`, or with `open_locked` for a [lock](#a-file-to-be-locked).
- **`lock` tries again** every `lock_retry` while another has the lock, and the thread does other work meanwhile. Limit it with `timeout`.
- **For a large file** there is [`read_file`](#streams-of-chunks), which takes a `File`.

The documentation of the module lists every difference.

### A file to be locked

`FileLock` is for a file that says who may write, as a program keeps one beside its data. It is locked until you drop it.

```rust
use std::{io, time::Duration};

use adaptif_gatotkaca_iouring::{
    ring::Handle,
    streams::fs::{File, FileLock},
    timers::timeout,
};

async fn alone(ring: &Handle) -> io::Result<()> {
    // Created if it is not there. Waits for whoever has it, here for 5 s at most.
    let lock = timeout(ring, Duration::from_secs(5), FileLock::lock(ring, "data/lock")).await??;
    lock.file().write_all("mine").await.0?;
    drop(lock);

    // With options of your own, and without waiting: `WouldBlock` if another has it.
    let lock = File::options().write(true).create(true).mode(0o600).try_open_locked(ring, "data/lock").await?;
    // Delete it, and only then let go.
    lock.remove().await
}
```

- **It excludes** every other `FileLock`, in this process too, and programs that lock with `fcntl(2)`, such as SQLite. `File::lock` is `flock(2)`, as in the
  standard library, and the two do not see each other: use one kind for a file.
- **It lasts until nobody can write any more**: clones of `lock.file()` keep it, and so does a write whose future you dropped, until the kernel is done.
- **It is that of the path.** A file that was removed or replaced in between is not handed out.
- **`truncate` is refused**: it would empty the file of another. Use `set_len(0)` once you have the lock.

### The operations on files

The module `fs` has what `File` is made of: `open`, `read_at`, `read`, `write_at`, `write`, `read_vectored`, `write_vectored`, `fsync`, `fdatasync`,
`ftruncate`, `statx` and `statx_path`. They do one step each, and work on any descriptor.

```rust
use std::io;

use adaptif_gatotkaca_iouring::{
    fs,
    ring::Handle,
};

async fn save(ring: &Handle, path: &str, bytes: Vec<u8>) -> io::Result<u64> {
    let options = fs::OpenOptions::new().write(true).create(true).truncate(true);
    let file = fs::open(ring, path, &options).await?;
    let (written, bytes) = fs::write_at(ring, &file, bytes, 0).await;
    // A write can take fewer bytes than there are, as with `pwrite(2)`.
    if written? < bytes.len() {
        return Err(io::ErrorKind::WriteZero.into());
    }
    fs::fdatasync(ring, &file).await?;
    let size = fs::statx(ring, &file).await?.stx_size;
    // Dropping `file` closes it too. This way an error of the close is told.
    if let Ok(close) = file.close(ring) {
        close.await?;
    }
    Ok(size)
}
```

`fs::OpenOptions` has the options and rules of the standard library: `read`, `write`, `append`, `truncate`, `create`, `create_new`, `mode` and
`custom_flags`. `fs::statx_path` asks about a file that is not open.

`read_at` and `write_at` take an offset. `read` and `write` use the file's own position, and work on pipes too. To read a whole file, see
[Streams](#streams-of-chunks).

An open file is a `SharedFd`: a counted handle, which every operation in flight on it keeps too. `SharedFd::new` takes over a `File`, a `TcpStream` or
any `OwnedFd`, and `try_into_owned` gives it back if no other handle is left. The file is closed with the last one.

## Sockets

`streams::net` has the sockets of the standard library, with the same names, methods, results and errors: `TcpListener`,
`TcpStream`, `UdpSocket`, `UnixListener`, `UnixStream` and `UnixDatagram`. What can wait is `async`. Where a socket is made the ring comes first, and
for `bind` and `connect` its [options](#options-of-sockets) last: `&SocketOptions::new()` for none.

```rust
use std::{io, time::Duration};

use adaptif_gatotkaca_iouring::{
    contracts::socket::SocketOptions,
    ring::Handle,
    streams::net::{TcpListener, TcpStream, UdpSocket},
};

async fn sockets(ring: &Handle) -> io::Result<()> {
    let listener = TcpListener::bind(ring, "127.0.0.1:0", &SocketOptions::new())?;
    let client = TcpStream::connect(ring, listener.local_addr()?, &SocketOptions::new().tcp_nodelay(true)).await?;
    let (server, peer) = listener.accept().await?;
    println!("{peer} connected");

    client.write_all("ping").await.0?;
    server.set_read_timeout(Some(Duration::from_secs(5)))?;
    let (count, buf) = server.read(Vec::with_capacity(4096)).await;
    assert_eq!((count?, &buf[..]), (4, &b"ping"[..]));

    let udp = UdpSocket::bind(ring, "127.0.0.1:0", &SocketOptions::new())?;
    udp.send_to("to myself", udp.local_addr()?).await.0?;
    let (result, buf) = udp.recv_from(Vec::with_capacity(1500)).await;
    let (count, from) = result?;
    assert_eq!((count, from), (buf.len(), udp.local_addr()?));
    Ok(())
}
```

| Socket | Make it with | What waits, with `.await` |
|---|---|---|
| `TcpListener` | `bind` | `accept`, `incoming().next()` |
| `TcpStream` | `connect`, `connect_timeout` | `read`, `read_exact`, `read_to_end`, `read_vectored`, `peek`, `write`, `write_all`, `write_vectored` |
| `UdpSocket` | `bind`, and `connect` to note a peer | `recv_from`, `recv`, `peek_from`, `peek`, `send_to`, `send` |
| `UnixListener` | `bind`, `bind_addr` | `accept`, `incoming().next()` |
| `UnixStream` | `connect`, `connect_addr`, `pair` | as `TcpStream`, without `peek` |
| `UnixDatagram` | `bind`, `bind_addr`, `unbound`, `pair`, and `connect` or `connect_addr` to note a peer | `recv_from`, `recv`, `send_to`, `send_to_addr`, `send` |

The methods with `_addr` take the address of a Unix socket as a value, such as an abstract one. Every type has `from_std`, `into_std`, `try_clone`,
`local_addr`, `take_error` and `set_nonblocking`, and what else the standard library has for it, such as `peer_addr`, `shutdown`, `set_nodelay`,
`set_quickack` or `join_multicast_v4`.

- **The buffer** is handed over and comes back with the result, unlike there. `read` replaces what was in it; to append, see [Buffers](#buffers).
- **To read and write at once**, give each task a handle of its own with `clone()`. It costs no system call.
- **Leave sockets in blocking mode.** Nothing here blocks the thread. After `set_nonblocking(true)` you get `WouldBlock`, as there.
- **Limit a wait with `set_read_timeout` and `set_write_timeout`**, not by dropping the future: a dropped receive can lose bytes that just came.
  When the limit is over the call ends with `WouldBlock`, as there.
- **Limit a connect** with `TcpStream::connect_timeout`, which ends with `TimedOut`, or with `send_timeout` among the options of `connect`. That one
  counts for each address on its own, ends with `WouldBlock`, and stays for the sends.
- **Look names up elsewhere.** `connect("example.org:80")` works, but blocks the thread of the ring while it asks, as there.
- **For a listener with many connections**, TCP or Unix, turn on the setting `accept_multishot`: one entry of the ring then accepts all of them.
- **For a UDP server** turn on the setting `udp_recv_from_multishot`: one entry of the ring then brings all messages, and `recv_from` copies each to
  your buffer. Without a copy, and with the buffers of a pool, it is `pool.recv_from(&udp)?`, where each message comes [with its
  sender](#streams-of-chunks).
- **For many connections** give the socket to a [pool](#streams-of-chunks): `pool.recv(&stream)`.

The documentation of the module lists every difference.

### Options of sockets

`SocketOptions` of `contracts::socket` is a list of options for TCP, UDP and Unix sockets, which you set on as many sockets as you like. It has what
the crate `socket2` has for them on Linux and a few more, without that dependency.

```rust
use std::{io, time::Duration};

use adaptif_gatotkaca_iouring::{
    contracts::socket::SocketOptions,
    ring::Handle,
    streams::net::TcpListener,
};

/// Each thread calls this with its own ring, and the kernel spreads the connections over them.
fn listen(ring: &Handle) -> io::Result<TcpListener> {
    let options = SocketOptions::new()
        .reuse_port(true)
        // The connections it accepts have these too.
        .tcp_nodelay(true)
        .keepalive(true)
        .tcp_keepalive_time(Duration::from_secs(60))
        .tcp_user_timeout(Duration::from_secs(30));
    TcpListener::bind(ring, "127.0.0.1:8080", &options)
}
```

| For | Options |
|---|---|
| every socket | `reuse_address`, `reuse_port`, `recv_buffer_size`, `send_buffer_size`, `recv_timeout`, `send_timeout`, `linger`, `priority`, `mark`, `bind_device`, `cpu_affinity`, `busy_poll`, `out_of_band_inline` |
| TCP | `tcp_nodelay`, `tcp_cork`, `tcp_quickack`, `keepalive`, `tcp_keepalive_time`, `tcp_keepalive_interval`, `tcp_keepalive_retries`, `tcp_user_timeout`, `tcp_congestion`, `tcp_mss`, `tcp_notsent_lowat`, `tcp_thin_linear_timeouts`, `tcp_defer_accept` |
| UDP | `broadcast`, `udp_segment` |
| multicast | `join_multicast_v4`, `leave_multicast_v4`, `join_multicast_v6`, `leave_multicast_v6`, `join_ssm_v4`, `leave_ssm_v4`, `multicast_if_v4`, `multicast_if_v6`, `multicast_ttl_v4`, `multicast_hops_v6`, `multicast_loop_v4`, `multicast_loop_v6`, `multicast_all_v4`, `multicast_all_v6` |
| IPv4 | `ttl_v4`, `min_ttl_v4`, `tos_v4`, `freebind_v4`, `ip_transparent_v4`, `recv_tos_v4` |
| IPv6 | `only_v6`, `unicast_hops_v6`, `min_hopcount_v6`, `tclass_v6`, `freebind_v6`, `ip_transparent_v6`, `recv_tclass_v6`, `recv_hoplimit_v6` |
| Unix | `passcred`, `passpidfd` |
| any other | `other(level, number, value)`, if its value is an `int` |

- **`bind` and `connect` set them before** the socket is bound or connected, which `reuse_port`, `only_v6` and a few others need. If one is refused, that is the
  error; with several addresses, the next one is tried.
- **For any other socket there is `options.apply(&socket)`**: one of the standard library, of `streams::net`, or a `SharedFd`. `Refused::option` says
  which option was refused.
- **They are set in the order you name them.**
- **With `apply`, set `recv_timeout` and `send_timeout` before `from_std`**, or use `set_read_timeout` afterwards: the ring keeps these limits, not the
  kernel. `bind` and `connect` see to that themselves.
- **It only sets.** There is nothing to read an option back, nor for packet filters (BPF), raw sockets and DCCP.
- **Control data is not read by these sockets.** What `recv_tos_v4`, `recv_tclass_v6`, `recv_hoplimit_v6`, `passcred` and `passpidfd` ask for comes only
  with a receive of your own, such as one with the hook `recv_msg_multi`.

### The operations themselves

The module `net` has what these types are made of: `accept`, `connect`, `recv`, `send`, `recv_from`, `send_to`, `recv_vectored` and
`send_vectored`. Make the socket with the standard library and hand it to `SharedFd`, the counted file handle that every operation takes.

```rust
use std::{io, net::TcpListener};

use adaptif_gatotkaca_iouring::{
    net,
    ring::{Handle, SharedFd},
};

async fn answer_one(ring: &Handle, listener: TcpListener) -> io::Result<()> {
    let listener = SharedFd::new(listener);
    let (socket, peer) = net::accept(ring, &listener, 0).await?;
    println!("{peer:?} connected");
    let (received, request) = net::recv(ring, &socket, Vec::with_capacity(4096), 0).await;
    if received? > 0 {
        net::send(ring, &socket, request, 0).await.0?;
    }
    Ok(())
}
```

Addresses are `net::Address`: `Ip`, `Unix`, or `Other` for a family that these crates do not know.

A receive of 0 bytes is the end of the stream. Time limits and the non-blocking mode of the socket have no effect here. A send can take only a part of a large buffer: pass `libc::MSG_WAITALL` as its flags, or
send the rest again, as the server under [Streams](#streams-of-chunks) does.

## Buffers

| Type | Read from (`send`, `write`) | Written to (`recv`, `read`) |
|---|---|---|
| `Vec<u8>`, `Box<[u8]>`, `Box<[u8; N]>` | yes | yes |
| `&'static [u8]`, `&'static [u8; N]`, `&'static str`, `Rc<[u8]>`, `Arc<[u8]>` | yes | |
| `Bytes` (with the feature `bytes`) | yes | |
| `BytesMut` (with the feature `bytes`) | yes | yes |
| your own | implement `IoBuf` | implement `IoBufMut` |

A read starts at the front of the buffer and leaves it with exactly what came. To receive **behind** what is there already, use
`into_spare`. Reserve first: a full buffer has no room, and reading into no room returns 0, which looks like the end.

```rust
use std::io;

use adaptif_gatotkaca_iouring::{
    bytes::{Bytes, BytesMut},
    contracts::buf::IoBufMut,
    net,
    ring::{Handle, SharedFd},
};

/// The next message that ends with a newline. What came behind it stays in `buf`.
async fn next_line(ring: &Handle, socket: &SharedFd, buf: &mut BytesMut) -> io::Result<Bytes> {
    loop {
        if let Some(end) = buf.iter().position(|&byte| byte == b'\n') {
            return Ok(buf.split_to(end + 1).freeze());
        }
        buf.reserve(4096);
        let (received, room) = net::recv(ring, socket, std::mem::take(buf).into_spare(), 0).await;
        *buf = room.into_inner();
        if received? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
}
```

`into_slice(range)` and `into_slice_mut(range)` use a part of a buffer. If the range does not fit, the error hands the buffer back. A `Vec` or
`BytesMut` can have more room than you asked for, so for `read_exact` say how much you want: `buf.into_slice_mut(..n)`.

To plug in a buffer of your own, or one of another crate, see the documentation of `contracts::buf`.

## Streams of chunks

`streams` brings a file or a connection as one `BytesMut` after another, each the memory the kernel wrote to.

| To read | Use | How it works |
|---|---|---|
| a file on a disk | `read_file(&ring, &file, range)` | the next chunk is read while you work on this one |
| a socket | `pool.recv(&socket)` | multishot: one entry receives all that comes |
| a `UdpSocket` or `UnixDatagram` | `pool.recv_from(&socket)?` | the same, and each message comes with its sender |
| a pipe or a terminal | `pool.read(&file)` | the same |

**With a handler, as a task.** `for_each` is one future, to spawn on your executor:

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

**With a loop.** An echo server's connection. All connections of a ring share one pool, so an idle one holds no buffer:

```rust
use std::io;

use adaptif_gatotkaca_iouring::{
    bytes::Buf,
    net,
    ring::{Handle, SharedFd},
    streams::Pool,
};

async fn echo(ring: &Handle, pool: &Pool, socket: SharedFd) -> io::Result<()> {
    let mut chunks = pool.recv(&socket);
    while let Some(chunk) = chunks.next().await? {
        // Take the bytes out to keep them. Nothing is copied.
        let mut rest = chunk.split().freeze();
        while !rest.is_empty() {
            let (sent, back) = net::send(ring, &socket, rest, 0).await;
            rest = back;
            rest.advance(sent?);
        }
    }
    Ok(())
}
```

**A UDP server**, with one entry of the ring for all messages:

```rust
use std::io;

use adaptif_gatotkaca_iouring::{
    ring::Handle,
    streams::{Pool, net::UdpSocket},
};

/// Sends every message back to whom it is from.
async fn echo_messages(ring: &Handle, server: UdpSocket) -> io::Result<()> {
    let pool = Pool::new(ring, 0)?;
    pool.recv_from(&server)?.for_each(async |message, from| server.send_to(message.split(), from).await.0.map(drop)).await
}
```

Make the pool once for each ring, with a number no other group of buffers has: `Pool::new(&ring, 0)?`. Numbers from 0 up are safe: the sockets with
`udp_recv_from_multishot` take the highest that is free.

- **A chunk is lent.** At the next call its memory is used again, without the allocator. To keep the bytes, take them out with `split`,
  `split_to` or `std::mem::take`.
- **One stream never blocks another.** If other tasks hold every buffer, a stream goes on with ordinary reads into memory of its own.
- **What comes too fast waits in the kernel**, and the sender with it.
- **Giving up a call of `next` loses nothing**, for example with `timeout`: what came is there for the following one. Dropping the stream does.
- **Take `recv_from` for messages.** With `recv` an empty message looks like the end of the stream, and anybody can send one.
- **A message of `recv_from` has a little less room** than `pool_buffer_size`, by `MESSAGE_HEAD` bytes for its address. A longer one is cut.

## Timers

`timers` has `sleep`, `sleep_until`, `timeout` and `timeout_at` (the module `timers` of the scheduler crate). The first argument says who keeps the timer, and you choose it each time:

| | The ring (`&Handle`) | A `GlobalTimer` |
|---|---|---|
| For | the limits of what one ring does | a deadline that holds on several threads |
| Costs | no lock, no system call of its own | a lock, and a thread that wakes your task |
| Your waker | is called on the thread of the ring | is called from another thread, and has to wake a ring that sleeps |

```rust
use std::{io, time::Duration};

use adaptif_gatotkaca_iouring::{
    ring::Handle,
    timers::{Deadline, GlobalTimer, sleep, timeout_at},
};

/// Runs on every thread, each with its own ring. All of them stop at the same time.
async fn work(ring: &Handle, global: &GlobalTimer, end: Deadline) -> io::Result<()> {
    timeout_at(global, end, async {
        loop {
            // Of this ring only.
            sleep(ring, Duration::from_millis(100)).await?;
        }
    })
    .await?
}
```

Make one `GlobalTimer::new()` and give each thread a clone. Its thread ends with the last of them. `GlobalTimer::build(&settings)` takes the
setting `timer_tick`. An end is a `Deadline` or an `Instant`: `Deadline::after(time)`, `Deadline::At(instant)` or `Deadline::Never`.

When the time of `timeout` or `timeout_at` is over, the result is an error of the kind `TimedOut`, and the future inside is dropped.

- **Prefer the ring.** For a socket, `set_read_timeout` is better still: it loses no data.
- **A timer is never early**, and up to a tick late (`timer_tick`, 1 ms).
- **The timers are those of [`adaptif-gatotkaca-timers`](https://crates.io/crates/adaptif-gatotkaca-timers)**, and so are `Deadline`, `Timers`,
  `TimerFuture` and `TimerError`. `sleep` takes whatever implements `Timers`, so also a wheel of that crate which you drive yourself.
- **A `Sleep` is pinned**, as its timer lies inside of it. `.await` sees to that; to poll or `reset` one, keep it with `std::pin::pin!` or `Box::pin`.
- **`Sleep::reset` moves a timer** for next to nothing: the way to have a limit that begins anew whenever something happens. To a time that
  has passed it can wake the task within the call: hold nothing across it that the waker takes.
- **One slot of the ring is kept for timers**, whatever their number (`timer_slot`).

## Driving the ring

One thread owns a ring and drives it. Your executor needs two calls:

| Call | When | What it does |
|---|---|---|
| `ring.submit()` | tasks are still ready to run | hands over what was started, delivers what is done, does not wait |
| `ring.park()` | no task is ready | the same, but sleeps in the kernel until something completes |
| `ring.park_timeout(time)` | as `park`, with a limit | for something of your own; [timers](#timers) end `park` by themselves |

Starting an operation makes no system call by itself: the entries wait until the next of these calls, so many go to the kernel at once. A
full queue is submitted early.

Dropping the `Scheduler` cancels what is in flight and waits for the kernel to let go of it, 2 seconds at most unless you set otherwise.

**A scheduler of your own** drives a `Ring` of `ring` directly. It implements `WorkQueue` of `contracts::work`, where the ring puts what
completions leave to do, and where it asks for room, for slots and for timers. Only `push` is a must; without the others an operation that finds no room
is refused, and there are no timers. The documentation of the crate `gatotkaca-iouring-core`, which the feature `ring` brings in, has a round by hand.

Never wait with `std::thread::sleep` on the thread of a ring: it sleeps over completions. Use `park_timeout`.

## Settings

`GkRingBuilder` holds every size, time and limit. One builder can make many rings.

```rust
use std::{io, time::Duration};

use adaptif_gatotkaca_iouring::scheduler::{GkRingBuilder, Scheduler};

fn for_many_connections() -> io::Result<Scheduler> {
    let settings = GkRingBuilder::new().entries(4096).completions(65_536).shutdown_wait(Duration::from_secs(30));
    Scheduler::build(&settings, ())
}
```

The ones you are most likely to change:

| Setting | Default | What it is |
|---|---|---|
| `entries` | 1024 | how many operations fit in the queue between two submits |
| `completions` | 2048 | how many operations can be open at once. **A server needs more than it has idle connections.** At most 65,536. The setter `entries` raises it to twice as many entries |
| `sq_poll` | `SqPoll::Off` | a kernel thread takes the entries, so submitting needs no system call. It uses a whole core: `SqPoll::On { idle }`, or `Pinned { idle, cpu }` |
| `io_poll` | `IoPoll::Off` | ask the disk instead of waiting for its interrupt: `Spin` or `Hybrid`. Such a ring only reads and writes files with `O_DIRECT` |
| `shutdown_wait` | 2 s | how long dropping the ring waits for the kernel. After that, who still waits is woken: what has no buffer of yours in flight ends with `NotConnected` (an `accept`, a `connect`, an open, a receive of messages, a `next`), and a read or write stays pending, as its buffer cannot come back: see "Cancelling and errors" |
| `accept_multishot` | off | a `TcpListener` or `UnixListener` accepts all connections with one entry, also before you ask for them |
| `accept_ahead` | 128 | how many of them may wait for you; then it pauses, and the others wait in the kernel |
| `udp_recv_from_multishot` | off | a `UdpSocket` receives all messages with one entry, also before you ask for them |
| `udp_recv_from_ahead` | 128 | how many of them may wait for you; then it pauses, and the kernel keeps what comes |
| `stop_idle_multishot` | on | an idle multishot socket gives up its slot when an operation needs one. **Off, `completions` has to be larger than the number of connections**: [below](#when-every-slot-is-in-use) |
| `file_chunk` | 128 KiB | the size of a chunk of `read_file`, and of each read of `File::read_to_end` |
| `pool_buffers` | 1024 | how many buffers a `Pool` has at most, a power of two up to 32,768; made when needed |
| `pool_buffer_size` | 16 KiB | the size of each: large enough for a whole message is best |
| `pool_ready` | 16 | how many of them wait in the kernel; grows by itself |
| `timer_tick` | 1 ms | how late a timer can be; finer ones wake the thread more often |

The others, whose defaults are mostly right:

| Setting | Default | What it is |
|---|---|---|
| `register_ring_fd` | on | the ring registers its own descriptor, which makes system calls faster: [below](#a-ring-for-one-short-job) |
| `task_run` | `TaskRun::Deferred` | when the kernel finishes the work of completions: when the ring asks. `Cooperative`: at any system call of the thread. `Immediate`: at once, by an interrupt |
| `wait` | one completion | how `park` sleeps: until so many `completions` are there, or after `at_most` until one is |
| `timer_slot` | on | keep one slot for the kernel's timer that ends the sleep of the ring. Off, timers work the same and cost a little more. Only used with `Deferred`, without `SqPoll` and `IoPoll` |
| `full_queue_submits` | 8 | how often a full queue is submitted to make room for an operation, before that ends with `EBUSY` |
| `submit_all` | on | the kernel goes on with the entries behind one that it refuses |
| `cancel_retry` | 10 ms | how soon the kernel is asked again to cancel what it did not find |
| `lock_retry` | 10 ms | how soon `File::lock` and `FileLock::lock` try again while another has the lock |
| `send_retry` | 1 ms | how soon a datagram is tried again on a peer that is full |
| `shutdown_poll` | 10 ms | the longest single sleep while the ring shuts down |
| `open_close_on_exec`, `accept_close_on_exec` | on | files and connections are not inherited by programs that you start |
| `send_no_signal` | on | a connection that is gone is the error `EPIPE`, never the signal `SIGPIPE` |

All fields are documented at `GkRingBuilder`, and `ring.settings()` tells what a ring was built with.

### When every slot is in use

A ring has `completions` slots, and one is kept for timers (`timer_slot`). Whatever is open takes one: an operation, and also each multishot entry, for as long as
it runs. If more operations are started than there are slots, the rest wait in line and start in order.

**Which sockets use multishot.** One entry then serves many connections or messages, which saves an entry for each:

| Socket | Multishot |
|---|---|
| `TcpListener`, `UnixListener` | if you turn on `accept_multishot` |
| `UdpSocket` | if you turn on `udp_recv_from_multishot`, but not with `SqPoll`; otherwise each receive is an entry of its own |
| a socket, pipe or terminal given to a [`Pool`](#streams-of-chunks) | always, but not with `SqPoll` |
| `TcpStream`, `UnixStream`, `UnixDatagram` by themselves | never |

**Idle ones make room.** Such an entry runs on between your calls, and so keeps its slot while nobody waits for it. When an operation waits in line
and no slot is free, the scheduler stops idle entries, only as many as slots are missing:

- **Idle** is a listener without a pending `accept`, a `UdpSocket` without a pending receive, and a stream of a pool between two calls of `next`, also
  if you gave up the last one, for example with `timeout`. One that a task waits for is never stopped.
- **Nothing is lost.** What came already waits for you, and what comes later waits in the kernel, as far as its own queue for the socket reaches.
- **It goes on by itself.** The next call starts the entry again. While others still wait for a slot, that call is an ordinary operation, which waits
  in the same line. Limit such a call with `set_read_timeout` and not by dropping it: an ordinary `accept` or receive that is dropped can lose what
  just came.
- **It has a price**: a cancel and a new entry each time. If your ring is often full, raise `completions` above the number of sockets it serves.

To turn it off:

```rust
use std::io;

use adaptif_gatotkaca_iouring::scheduler::{GkRingBuilder, Scheduler};

fn idle_sockets_keep_their_slot() -> io::Result<Scheduler> {
    let settings = GkRingBuilder::new().completions(8192).accept_multishot(true).stop_idle_multishot(false);
    Scheduler::build(&settings, ())
}
```

**Then `completions` has to be larger than the number of connections**, or the ring can hang. A multishot socket keeps its slot until it is dropped, and
so does each connection in a `Pool`, also while its task does something else. With as many of them as slots, nothing else ever gets one: every task
waits to send its answer, and none gives up the slot that another needs. There is no error, the connections just stop.

Count one slot for each connection in a pool, each listener with `accept_multishot` and each `UdpSocket` with `udp_recv_from_multishot`, one for timers,
and those for what else is open at once, such as sends and file reads. If you cannot limit the number of connections, leave the setting on.

Entries that you start yourself with `start_entries` are never stopped, unless you offer them: implement `Idle` and call `Handle::offer_slot`. For an
operation of your own that goes on while its task does something else, call `Op::set_aside`: it gives its slot back as soon as the kernel is done, and with
`WhileAside::MayStop` also when another operation needs it.

### A ring for one short job

If you do not serve a network, and only make a ring to read something and drop it again, turn `register_ring_fd` off:

```rust
use std::io;

use adaptif_gatotkaca_iouring::scheduler::{GkRingBuilder, Scheduler};

fn for_a_short_job() -> io::Result<Scheduler> {
    Scheduler::build(&GkRingBuilder::new().register_ring_fd(false), ())
}
```

By default a ring registers its own descriptor with the kernel, which saves about 40 ns of each system call. But a thread has only 16 places
for that, which all its rings share. A ring that makes a few calls gains nothing from one, and can take it from a ring that lives long: that
one still works, only without the saving.

| The ring | `register_ring_fd` |
|---|---|
| made for a few reads, then dropped | off |
| lives long or makes many calls, for sockets **or files** | on, the default |

It is about the places, not about speed: from no read to 10 reads, the whole life of a ring took the same with it and without (21 to 42 µs).
With 100 reads and more it tends to be faster on.

## Extensions

An `Extension` is code that runs at fixed points while the ring is driven: counters, wakes from other threads, buffers that are
registered for the whole ring. It is a type parameter, so a method you leave out costs nothing. Two extensions combine as a tuple.

```rust
use std::{cell::Cell, io};

use adaptif_gatotkaca_iouring::{
    ring::Handle,
    scheduler::{Extension, GkRingBuilder, Round, Scheduler},
};

/// Counts what completed.
#[derive(Default)]
struct Counter(Cell<usize>);

impl Extension for Counter {
    fn after_reap(&self, _ring: &Handle, round: Round) {
        self.0.set(self.0.get() + round.completions);
    }
}

fn counted() -> io::Result<Scheduler<Counter>> {
    Scheduler::build(&GkRingBuilder::new(), Counter::default())
}
```

`ring.extension()` gives it back to you. To choose one at run time, use `Rc<dyn Extension>`. The methods, all optional:

| Method | When it is called, or what it decides |
|---|---|
| `settings` | before the ring is built: change what the extension needs to be otherwise |
| `attached` | the ring was built: register buffers and files, open inboxes |
| `before_enter` | at the start of each round: start what is to go along |
| `publish` | the last thing before the kernel is entered: hand over memory that it shares, such as buffers given back |
| `before_sleep` | `park` is about to sleep; return false if there is work |
| `wait`, `limit` | for how many completions to sleep, and how long at most |
| `after_wait` | awake again, before the completions are looked at |
| `after_reap` | the completions are delivered; told of the `Round` |
| `again` | whether to have another round at once |
| `wake` | how to wake a task, with the result of its operation |
| `shutdown`, `hold_shutdown` | the ring is being dropped, and whether to wait before what is in flight is cancelled |

The documentation of `Extension` lists which method serves which feature.

## Advanced features

The module `advanced` has a ready-made hook for each. They are plumbing: you keep the memory they point to, and most are started with
the `unsafe` function `Handle::start_entries`. For anything else the kernel offers, `Handle::with_submitter` gives you the `Submitter` of `io-uring`.

What else a `Handle` has for this: `cancel` and `cancel_or_later` for what `start_entries` began, `open_inbox` and `close_inbox` for messages,
`start_for_inbox` for entries that have to be possible while every slot is in use, `has_waiting` to see whether operations wait for a slot, and `backlog`
for what waits between the ring and the kernel. `is_closed` says whether the ring is gone.

If the ring is dropped before the kernel is done with your entries (`shutdown_wait` was over), no completion comes any more. Your owner then hears
`Completions::closed`, once: wake there who waits for it. The owner itself is kept, as the kernel may still use what it holds. A task that waits for an
operation is woken as well. What its future says then is `Operation::lost`: nothing unless the operation says otherwise, as a buffer cannot come back.

| Feature | Hooks | Linux |
|---|---|---|
| Multishot: one entry, many completions | `poll_multi`, `accept_multi`, `recv_multi`, `recv_msg_multi`, `read_multi` | 5.13 to 6.7 |
| Groups of buffers that the kernel picks from | `register_buf_ring` with `BufRingMemory` and `BufRingUse`, `buf_ring_offset`, `unregister_buf_ring` | 5.19 to 6.12 |
| Several of these buffers at once | `recv_bundle`, `recv_multi_bundle` | 6.10 |
| Zero-copy sends | `send_zc`, `send_msg_zc`, `was_copied` | 6.0 to 6.2 |
| A send of several pieces | `send_vectored` | **6.17** |
| Registered buffers | `register_buffers`, `set_buffer`, `clear_buffer`, `unregister_buffers`, `read_fixed`, `write_fixed`, `send_zc_fixed` | 5.19 to 6.0 |
| The same, for a zero-copy send of several pieces | `send_msg_zc_fixed` | **6.15** |
| Registered files | `register_files`, `set_files`, `let_kernel_pick`, `unregister_files`, `accept_direct`, `accept_multi_direct`, `open_direct`, `close_direct` | 5.19 to 6.0 |
| Chains, and a time limit for one entry | `chain`, `quiet_chain`, `with_timeout` | 5.3 to 5.17 |
| Waking the ring from another ring or thread | `InboxAddress`, `futex_wait` | 5.18 to 6.13 |
| A timer that goes off again and again | `Alarm` | 6.4 |
| Cancelling all that runs on a file | `cancel_file` | 5.19 |
| Socket options, also for registered sockets | `set_socket_option` | 6.7 |
| Limits for the worker threads of the kernel | `max_workers` | 5.15 |
| The descriptor of the ring, registered by default | `register_ring_fd`, `unregister_ring_fd` | 5.18 |
| Polling | the settings `sq_poll` and `io_poll` | 5.13, 5.1 |

A hook exists only if the kernel [you build for](#install) has it: with `GK_RING_KERNEL=6.13` those in bold are missing.

**A message from another thread**, which also wakes a ring that sleeps:

```rust
use std::{cell::RefCell, io, rc::Rc, thread};

use adaptif_gatotkaca_iouring::{
    advanced::InboxAddress,
    contracts::completion::{Completion, Completions},
    ring::Handle,
};

/// Hears of each message.
#[derive(Default)]
struct Messages(RefCell<Vec<i32>>);

impl Completions for Messages {
    fn completed(&self, message: Completion) {
        self.0.borrow_mut().push(message.res);
    }
}

fn ask_a_thread(ring: &Handle) -> io::Result<Rc<Messages>> {
    let messages = Rc::new(Messages::default());
    let inbox = ring.open_inbox(messages.clone())?;
    let address = InboxAddress::new(ring, inbox)?;
    thread::spawn(move || address.post(42));
    Ok(messages)
}
```

**An operation of your own** implements `Operation`: the entry for the kernel, and what to make of the answer. `fs` and `net` are made
the same way.

```rust
use std::io;

use adaptif_gatotkaca_iouring::{
    contracts::target::AsTarget,
    io_uring::{opcode, squeue::Entry},
    ring::{Operation, SharedFd},
    with_target,
};

/// Set the length of a file.
struct Truncate {
    file: SharedFd,
    len: u64,
}

// SAFETY: the entry has no pointers, and the value keeps the file open.
unsafe impl Operation for Truncate {
    type Output = io::Result<()>;

    fn entry(&mut self) -> Entry {
        with_target!(self.file.target(), |fd| opcode::Ftruncate::new(fd, self.len).build())
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        result.map(drop)
    }
}
```

Start it with `ring.start(Truncate { file, len }).await`.

If the ring is dropped while the kernel still has the operation, its future never ends, unless the operation has `lost`. That returns what the
future says then, and may free nothing the entry points to, as the kernel may still use it: leak it. `Truncate` points to nothing, so it could have

```rust,ignore
    fn lost(self) -> Result<Self::Output, Self> {
        Ok(Err(io::ErrorKind::NotConnected.into()))
    }
```

An operation that owns a buffer of its caller leaves `lost` as it is: the buffer cannot be handed back.

## Cancelling and errors

**Dropping a future cancels its operation.** The buffer and the file stay alive inside the ring until the kernel is done. A connection
that was accepted, or a file that was opened, in that moment is closed.

| To | Do | What you get |
|---|---|---|
| give up | drop the future, or let `timeout` do it | nothing: what was received just then is lost |
| stop it, and know how far it was | `op.cancel()`, then `.await` it as before | the buffer, with the bytes that came or an error, mostly `ECANCELED` |
| limit a socket | `set_read_timeout`, `set_write_timeout` | the buffer, and `WouldBlock`. Nothing is lost |
| do something else first | `op.set_aside(..)`, and `.await` it later | the result, as if nothing had happened |

The last is for an operation that goes on while its task does something else. It gives its slot back as soon as the kernel is done, and not only when
you ask for the result:

```rust
use std::io;

use adaptif_gatotkaca_iouring::{
    fs,
    ring::{Handle, Op, Operation, SharedFd, WhileAside},
};

/// Reads while it asks for the size.
async fn read_and_ask(ring: &Handle, file: &SharedFd) -> io::Result<(Vec<u8>, u64)> {
    let mut read = fs::read_at(ring, file, Vec::with_capacity(4096), 0);
    read.set_aside(WhileAside::GoesOn);
    let size = fs::statx(ring, file).await?.stx_size;
    let (count, buf) = read.await;
    count.map(|_| (buf, size))
}

/// Stops an operation, and tells what became of it.
async fn stop<O: Operation>(mut op: Op<O>) -> O::Output {
    op.cancel();
    op.await
}
```

`WhileAside::MayStop` is for one that can last, such as a receive: it may be [stopped for another](#when-every-slot-is-in-use) that needs the slot.

Errors of the kernel arrive as they are, with their errno. The crates add only these, and none allocates while a ring runs:

| Error | Means |
|---|---|
| `ErrorKind::NotConnected` | the ring is closed or shuts down |
| `EBUSY` | the submission queue is full, and could not be emptied |
| `ErrorKind::OutOfMemory` | every slot is in use, for what cannot wait in line (`start_entries`, `open_inbox`) |
| `ErrorKind::InvalidInput` | an argument that cannot be right |
| `EAGAIN`, the kind `WouldBlock` | the time limit of a socket is over, or it is in non-blocking mode and would have to wait |
| `ErrorKind::TimedOut` | the time of `timeout`, `timeout_at` or `connect_timeout` is over |
| `ECANCELED` | `Op::cancel` came before the kernel saw the operation |
| `EAFNOSUPPORT` | an address of a family that the crates do not know |
| `ErrorKind::UnexpectedEof`, `WriteZero` | from `read_exact` and `write_all`, as in the standard library |
| `ErrorKind::Unsupported` | the kernel is too old for a ring, or whoever drives the ring keeps no timers |

`SocketOptions::apply` has an error of its own, `Refused`, which names the option. It turns into the `io::Error` of the kernel with `?`.

## Measurements

One pinned core, Linux 7.0, 2026-12-28 and 29; medians. They show what these crates cost and save, not what your program will do: measure
that with your own traffic. All numbers and how they were measured: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#speed).

**What the convenience costs**, against the bare `io-uring` crate. A callback is a `Completions` owner, a future is what `fs` and `net`
return:

| Operation | Bare `io-uring` | Callback | Future |
|---|---|---|---|
| Receive 64 bytes, 32 at a time | 1264 ns | 1293 ns | 1324 ns (+5 %) |
| Receive 64 bytes, one at a time | 1897 ns | 1951 ns | 2004 ns (+6 %) |
| Nothing (`NOP`), 32 at a time | 93 ns | 113 ns | 132 ns |
| Nothing (`NOP`), one at a time | 371 ns | 400 ns | 423 ns |

**What a pool saves**, for each message on 32 Unix sockets, received into `BytesMut`:

| Message | `net::recv` | `Pool` | Saved |
|---|---|---|---|
| 64 bytes | 1335 ns | 989 ns | 26 % |
| 4 KiB | 1940 ns | 1589 ns | 18 % |
| 16 KiB | 2513 ns | 2206 ns | 12 % |

With all 1024 buffers in the kernel, a message of 16 KiB takes 3189 ns, because each lands in memory that is in no cache. That is what
`pool_ready` prevents.

**What multishot saves for listeners and UDP**, TCP connections and messages of 64 bytes on loopback, each:

| What | Off | On |
|---|---|---|
| 64 connections that wait, with `incoming` | 3.44 µs | 2.45 µs |
| 64 connections that wait, with `accept`, which asks for the address | 3.58 µs | 3.09 µs |
| 32 messages that wait, with `UdpSocket::recv_from` | 1.38 µs | 0.77 µs |
| 1 message that is there already | 1.51 µs | 1.61 µs |

With `Pool::recv_from` the 32 messages took 0.68 to 0.71 µs each. So turn it on for sockets that are busy; one that lives for a single message, or a
`UnixListener` whose connections come one at a time and are there before you ask, is slower with it.

**Files.** `read_file` is as fast as a loop of `read_at`: 1.89 against 1.86 GB/s from an NVMe drive, 7.7 against 8.0 GB/s from memory (the
ranges overlap). Several reads at once were not reliably faster, as the kernel reads ahead by itself. `File::read_to_end` of a cached file took 2.7 µs for
1 KiB and 38.5 ms for 64 MiB on ext4, that of the standard library 2.2 µs and 37.5 ms. On tmpfs the ring is much slower for small reads: 13.1 against 1.7 µs.

**Smaller things:**

| What | Result |
|---|---|
| `BytesMut` against `Vec`, a read of 64 bytes | about 10 ns more, of 780 |
| A time limit on a socket read | about 90 ns more, of 3 µs |
| An extension that does nothing | no difference |
| Registering the descriptor of the ring (on by default) | 385 against 420 ns for one `NOP` at a time |
| Refusing an operation, ring closed | 9 ns, nothing allocated |
| 1000 operations at once on a ring with 64 slots | 333 ns each |
| `SqPoll`, 32 `NOP`s at a time | 220 against 123 ns: **slower**, as a `NOP` leaves the other core nothing to do |

**Sockets, TCP on loopback**, 64 bytes on each of 32 connections: `TcpStream::read` took 4.8 to 4.9 µs, `net::recv` 4.5 to 4.8, and with
a time limit 4.9 to 5.1. A blocking `read` of the standard library took 4.1 when the bytes were there already, which is the case that suits
it: the ring pays when many connections wait.

Not measured yet: TCP over a real network, and a comparison with `monoio-gatotkaca-zc` on real traffic.

## Good to know

- **One thread for each ring.** Handles, files and futures stay on it. Run one ring on each core, and send messages between them.
- **Do not wait for the last before you poll the first.** An operation keeps its slot until its result was taken. A task that starts more
  operations than there are slots and waits for one of the last hangs. `Op::set_aside` is for those whose result can wait.
- **Multishot receives can miss the end of a Unix stream**, if the peer sends much and closes right behind it (a bug of Linux 7.0,
  [GOTCHAS](docs/GOTCHAS.md)). `Pool` avoids it: it starts a new entry in time, and uses ordinary receives with `SqPoll`. With `recv_multi` of
  `advanced` do what its documentation says.
- **A Unix datagram must not wait in the kernel.** With `send` or `send_to` of `net` a message that finds the peer full arrives
  empty ([a bug of Linux 7.0](docs/KERNEL_BUG.md)). `UnixDatagram` of `streams::net` avoids it.
- **A read or write that outlives its ring never ends**, if the shutdown gave up before the kernel was done with it (`shutdown_wait` was over). Its
  task is woken: ask `is_closed` of the handle there, and drop the future. That is safe, and leaks the buffer, to which the kernel may still write.
  What has no buffer of yours ends with `NotConnected` by itself: `accept`, `connect`, `open`, `fsync`, `statx`, `close`.
- **No `IO_DRAIN`.** While such an entry waits, the kernel can cancel nothing, and a shutdown takes its whole time.
- **`read_file` is not for `O_DIRECT`**, which needs aligned buffers.
- **A pool grows** when it is needed and does not shrink.
- **`IoPoll`** was only seen to be refused here, as the drive at hand has no queues for it.

## Development

```sh
just            # list the recipes
just verify     # everything: format, lint, tests, miri
just test-watch <filter>
```

The examples in this file are compiled with the tests, and the first one runs.

The tests need a kernel with io_uring. Besides ordinary tests there are random ones (`storm.rs`), and the raw memory code runs under miri.

| Read | For |
|---|---|
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | how it is built, and every measurement |
| [docs/QA.md](docs/QA.md) | why it is built that way |
| [docs/GOTCHAS.md](docs/GOTCHAS.md) | what went wrong, and what prevents it |
| [docs/CHANGELOG.md](docs/CHANGELOG.md) | what changed |
| [AGENTS.md](AGENTS.md) | the rules for working on it |

## Credits

The ring at the heart of this library grew out of the io_uring driver of [Monoio](https://github.com/monoio-rs/monoio), ByteDance's
thread-per-core runtime. That an operation owns its buffer and its file until the kernel is done with them, and much of what we know
about io_uring, we learned from reading it and running it, with great joy and admiration. Thank you to ByteDance and the Monoio
contributors: <https://github.com/monoio-rs/monoio>.

Every entry here is built, and every completion read, with the [`io-uring`](https://github.com/tokio-rs/io-uring) crate of the Tokio
team, and the timer wheel of `adaptif-gatotkaca-timers` descends from Tokio's as well. It is a pleasure to build on work this careful. Thank you to the Tokio team:
<https://github.com/tokio-rs/io-uring>.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this work by you, as defined in the Apache-2.0 license, shall
be dual licensed as above, without any additional terms or conditions.

The crates hold code adapted from Monoio, and through it from Tokio; their copyright notices are in [NOTICE](./NOTICE) and
[LICENSE-THIRD-PARTY](./LICENSE-THIRD-PARTY).

Copyright © 2026 [PT Adaptif Sinergi Dinamis](https://adaptif.co.id/).
