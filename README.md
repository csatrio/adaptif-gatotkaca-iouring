# adaptif-gatotkaca-iouring

io_uring for Rust, in small crates: one ring, one thread, no hidden runtime. Start file and network operations as futures, receive
straight into `BytesMut` without a copy, and use the advanced features of the kernel (multishot, buffer rings, zero-copy, `SQPOLL`) where
you need them.

- **Safe to cancel.** An operation owns its buffer and its file until the kernel is done with them, also if you drop its future.
- **Thin.** A 64-byte receive as a future takes about 5 % longer than with the bare `io-uring` crate ([Measurements](#measurements)).
- **Any executor.** The futures use standard wakers. You bring the loop that polls the tasks; the ring tells you when to sleep.
- **Everything is a setting** with a default, and what you do not use costs nothing.

Needs **Linux 6.13** or newer. Built with Rust 1.100. The crates are used by path or git; they are not on crates.io, and the interfaces
can still change.

**Contents:** [The crates](#the-crates) · [Install](#install) · [Quick start](#quick-start) · [Files](#files) · [Sockets](#sockets) ·
[Buffers](#buffers) · [Streams](#streams-of-chunks) · [Timers](#timers) · [Driving the ring](#driving-the-ring) · [Settings](#settings) ·
[Extensions](#extensions) · [Advanced features](#advanced-features) · [Cancelling and errors](#cancelling-and-errors) ·
[Measurements](#measurements) · [Good to know](#good-to-know) · [Development](#development)

## The crates

| Crate | What it is for | You need it |
|---|---|---|
| [`gk-ring-core`](crates/gk-ring-core) | The ring, the operations on files (`fs`) and sockets (`net`), and the hooks for advanced features (`advanced`) | always |
| [`gk-ring-scheduler`](crates/gk-ring-scheduler) | Drives the ring: when to enter the kernel, how long to sleep, trying again, shutting down | always, unless you write your own |
| [`gk-ring-bytes`](crates/gk-ring-bytes) | Lets `Bytes` and `BytesMut` be buffers of the ring | to use `bytes` |
| [`gk-ring-streams`](crates/gk-ring-streams) | The sockets of the standard library (`net`); files, sockets and pipes as streams of `BytesMut` chunks, with multishot receives and a pool of buffers | for networking, or to read much |
| [`gk-ring-timers`](crates/gk-ring-timers) | `sleep` and `timeout`, on the ring's own timers or on a `GlobalTimer` for all threads | to wait for a time |
| [`gk-ring-contracts`](crates/gk-ring-contracts) | The traits and settings the others share, without any dependency | to plug in your own buffers, files or scheduler |
| [`gk-ring-utils`](crates/gk-ring-utils) | `GkRingArc`, a smaller `Arc` | rarely |
| [`gk-timer-wheel`](crates/gk-timer-wheel) | The timer wheel under both, with the standard library only | to build timers of your own |

```text
your tasks and executor
   │
   ├── gk-ring-streams      sockets as in std, chunks from files, sockets and pipes
   ├── gk-ring-core         fs, net, advanced, your own operations
   │
gk-ring-scheduler           submit, park, extensions
   │
gk-ring-core (ring)  ─────  the kernel
```

The core only queues entries, hands them to the kernel when told, and takes completions off. Every decision about time and order is the
scheduler's. That is why you can replace either.

## Install

```toml
[dependencies]
gk-ring-core = { path = "../adaptif-gatotkaca-iouring/crates/gk-ring-core" }
gk-ring-scheduler = { path = "../adaptif-gatotkaca-iouring/crates/gk-ring-scheduler" }
# For buffer traits, completions, socket options and settings by name; no crate names them for another:
gk-ring-contracts = { path = "../adaptif-gatotkaca-iouring/crates/gk-ring-contracts" }
# For sockets, BytesMut and streams:
gk-ring-bytes = { path = "../adaptif-gatotkaca-iouring/crates/gk-ring-bytes" }
gk-ring-streams = { path = "../adaptif-gatotkaca-iouring/crates/gk-ring-streams" }
bytes = ">=1.9"
# For sleep and timeout:
gk-ring-timers = { path = "../adaptif-gatotkaca-iouring/crates/gk-ring-timers" }
# For operations of your own, whose entries are of this crate:
io-uring = ">=0.7.17"
```

These versions are minimums, and `cargo update` takes the newest. Ask for `bytes` and `io-uring` as here: their types go from your code to these crates, so
both have to use the same version. `cargo tree -d` lists a crate that is there twice. `libc` stays with its stable versions (0.2.160 or newer).

`gk-ring-core` has the features `fs` and `net`, both on by default.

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

use gk_ring_core::{fs, ring::Handle};
use gk_ring_scheduler::Scheduler;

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

`gk_ring_core::fs` has `open`, `read_at`, `read`, `write_at`, `write`, `fsync`, `fdatasync`, `statx` and `statx_path`.

```rust
use std::io;

use gk_ring_core::{fs, ring::Handle};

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

`read_at` and `write_at` take an offset. `read` and `write` use the file's own position, and work on pipes too. To read a whole file, see
[Streams](#streams-of-chunks).

## Sockets

`gk_ring_streams::net` has the sockets of the standard library, with the same names, methods, results and errors: `TcpListener`,
`TcpStream`, `UdpSocket`, `UnixListener`, `UnixStream` and `UnixDatagram`. What can wait is `async`. Where a socket is made the ring comes first, and
for `bind` and `connect` its [options](#options-of-sockets) last: `&SocketOptions::new()` for none.

```rust
use std::{io, time::Duration};

use gk_ring_contracts::socket::SocketOptions;
use gk_ring_core::ring::Handle;
use gk_ring_streams::net::{TcpListener, TcpStream, UdpSocket};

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

- **The buffer** is handed over and comes back with the result, unlike there.
- **To read and write at once**, give each task a handle of its own with `clone()`. It costs no system call.
- **Leave sockets in blocking mode.** Nothing here blocks the thread. After `set_nonblocking(true)` you get `WouldBlock`, as there.
- **Limit a wait with `set_read_timeout` and `set_write_timeout`**, not by dropping the future: a dropped receive can lose bytes that just came.
- **Look names up elsewhere.** `connect("example.org:80")` works, but blocks the thread of the ring while it asks, as there.
- **For a listener with many connections**, TCP or Unix, turn on the setting `accept_multishot`: one entry of the ring then accepts all of them.
- **For a UDP server** turn on the setting `udp_recv_from_multishot`: one entry of the ring then brings all messages, and `recv_from` copies each to
  your buffer. Without a copy, and with the buffers of a pool, it is `pool.recv_from(&udp)?`, where each message comes [with its
  sender](#streams-of-chunks).
- **For many connections** give the socket to a [pool](#streams-of-chunks): `pool.recv(&stream)`.

The documentation of the module lists every difference.

### Options of sockets

`SocketOptions` of `gk-ring-contracts` is a list of options for TCP, UDP and Unix sockets, which you set on as many sockets as you like. It has what
the crate `socket2` has for them on Linux, such as keepalive, buffer sizes, `SO_REUSEPORT`, congestion control and multicast groups, without that
dependency.

```rust
use std::{io, time::Duration};

use gk_ring_contracts::socket::SocketOptions;
use gk_ring_core::ring::Handle;
use gk_ring_streams::net::TcpListener;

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

- **`bind` and `connect` set them before** the socket is bound or connected, which `reuse_port`, `only_v6` and a few others need. If one is refused, that is the
  error; with several addresses, the next one is tried.
- **For any other socket there is `options.apply(&socket)`**: one of the standard library, of `gk_ring_streams::net`, or a `SharedFd`. `Refused::option` says
  which option was refused.
- **They are set in the order you name them.**
- **With `apply`, set `recv_timeout` and `send_timeout` before `from_std`**, or use `set_read_timeout` afterwards: the ring keeps these limits, not the
  kernel. `bind` and `connect` see to that themselves.
- **An option without a method** goes in with `other(level, number, value)`, if its value is an `int`.
- **It only sets.** There is nothing to read an option back, nor for packet filters (BPF), raw sockets and DCCP.

### The operations themselves

`gk_ring_core::net` has what these types are made of: `accept`, `connect`, `recv`, `send`, `recv_from`, `send_to`, `recv_vectored` and
`send_vectored`. Make the socket with the standard library and hand it to `SharedFd`, the counted file handle that every operation takes.

```rust
use std::{io, net::TcpListener};

use gk_ring_core::{net, ring::{Handle, SharedFd}};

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

A receive of 0 bytes is the end of the stream. Time limits and the non-blocking mode of the socket have no effect here. A send can take only a part of a large buffer: pass `libc::MSG_WAITALL` as its flags, or
send the rest again, as the server under [Streams](#streams-of-chunks) does.

## Buffers

| Type | Read from (`send`, `write`) | Written to (`recv`, `read`) |
|---|---|---|
| `Vec<u8>`, `Box<[u8]>`, `Box<[u8; N]>` | yes | yes |
| `&'static [u8]`, `&'static str`, `Rc<[u8]>`, `Arc<[u8]>` | yes | |
| `Bytes` (with `gk-ring-bytes`) | yes | |
| `BytesMut` (with `gk-ring-bytes`) | yes | yes |
| your own | implement `IoBuf` | implement `IoBufMut` |

A read starts at the front of the buffer and leaves it with exactly what came. To receive **behind** what is there already, use
`into_spare`. Reserve first: a full buffer has no room, and reading into no room returns 0, which looks like the end.

```rust
use std::io;

use bytes::{Bytes, BytesMut};
use gk_ring_bytes as _; // makes `BytesMut` a buffer of the ring
use gk_ring_contracts::buf::IoBufMut;
use gk_ring_core::{net, ring::{Handle, SharedFd}};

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

`into_slice(range)` and `into_slice_mut(range)` use a part of a buffer. If the range does not fit, the error hands the buffer back.

To plug in a buffer of your own, or one of another crate, see the documentation of `gk_ring_contracts::buf`.

## Streams of chunks

`gk-ring-streams` brings a file or a connection as one `BytesMut` after another, each the memory the kernel wrote to.

| To read | Use | How it works |
|---|---|---|
| a file on a disk | `read_file(&ring, &file, range)` | the next chunk is read while you work on this one |
| a socket | `pool.recv(&socket)` | multishot: one entry receives all that comes |
| a `UdpSocket` or `UnixDatagram` | `pool.recv_from(&socket)?` | the same, and each message comes with its sender |
| a pipe or a terminal | `pool.read(&file)` | the same |

**With a handler, as a task.** `for_each` is one future, to spawn on your executor:

```rust
use std::io;

use gk_ring_core::{fs, ring::Handle};
use gk_ring_streams::read_file;

async fn count_lines(ring: &Handle, path: &str) -> io::Result<usize> {
    let file = fs::open(ring, path, &fs::OpenOptions::new().read(true)).await?;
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

use bytes::Buf;
use gk_ring_core::{net, ring::{Handle, SharedFd}};
use gk_ring_streams::Pool;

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

Make the pool once for each ring, with a number no other group of buffers has: `Pool::new(&ring, 0)?`.

- **A chunk is lent.** At the next call its memory is used again, without the allocator. To keep the bytes, take them out with `split`,
  `split_to` or `std::mem::take`.
- **One stream never blocks another.** If other tasks hold every buffer, a stream goes on with ordinary reads into memory of its own.
- **What comes too fast waits in the kernel**, and the sender with it.

## Timers

`gk_ring_timers` has `sleep`, `sleep_until`, `timeout` and `timeout_at`. The first argument says who keeps the timer, and you choose it each time:

| | The ring (`&Handle`) | A `GlobalTimer` |
|---|---|---|
| For | the limits of what one ring does | a deadline that holds on several threads |
| Costs | no lock, no system call of its own | a lock, and a thread that wakes your task |
| Your waker | is called on the thread of the ring | is called from another thread, and has to wake a ring that sleeps |

```rust
use std::{io, time::Duration};

use gk_ring_core::ring::Handle;
use gk_ring_timers::{Deadline, GlobalTimer, sleep, timeout_at};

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

Make one `GlobalTimer::new()` and give each thread a clone. Its thread ends with the last of them.

- **Prefer the ring.** For a socket, `set_read_timeout` is better still: it loses no data.
- **A timer is never early**, and up to a tick late (`timer_tick`, 1 ms).
- **`Sleep::reset` moves a timer** for next to nothing: the way to have a limit that begins anew whenever something happens.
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

Never wait with `std::thread::sleep` on the thread of a ring: it sleeps over completions. Use `park_timeout`.

## Settings

`GkRingBuilder` holds every size, time and limit. One builder can make many rings.

```rust
use std::{io, time::Duration};

use gk_ring_scheduler::{GkRingBuilder, Scheduler};

fn for_many_connections() -> io::Result<Scheduler> {
    let settings = GkRingBuilder::new().entries(4096).completions(65_536).shutdown_wait(Duration::from_secs(30));
    Scheduler::build(&settings, ())
}
```

The ones you are most likely to change:

| Setting | Default | What it is |
|---|---|---|
| `entries` | 1024 | how many operations fit in the queue between two submits |
| `completions` | 2048 | how many operations can be open at once. **A server needs more than it has idle connections.** At most 65,536 |
| `sq_poll` | off | a kernel thread takes the entries, so submitting needs no system call. It uses a whole core |
| `io_poll` | off | ask the disk instead of waiting for its interrupt; only for `O_DIRECT` |
| `shutdown_wait` | 2 s | how long dropping the ring waits for the kernel |
| `accept_multishot` | off | a `TcpListener` or `UnixListener` accepts all connections with one entry, also before you ask for them |
| `accept_ahead` | 128 | how many of them may wait for you; then it pauses, and the others wait in the kernel |
| `udp_recv_from_multishot` | off | a `UdpSocket` receives all messages with one entry, also before you ask for them |
| `udp_recv_from_ahead` | 128 | how many of them may wait for you; then it pauses, and the kernel keeps what comes |
| `stop_idle_multishot` | on | an idle multishot socket gives up its slot when an operation needs one. **Off, `completions` has to be larger than the number of connections**: [below](#when-every-slot-is-in-use) |
| `file_chunk` | 128 KiB | the size of a chunk of `read_file` |
| `pool_buffers` | 1024 | how many buffers a `Pool` has at most; made when needed |
| `timer_tick` | 1 ms | how late a timer can be; finer ones wake the thread more often |
| `send_retry` | 1 ms | how soon a datagram is tried again on a peer that is full |
| `pool_buffer_size` | 16 KiB | the size of each: large enough for a whole message is best |
| `pool_ready` | 16 | how many of them wait in the kernel; grows by itself |

The others (`task_run`, `register_ring_fd`, `submit_all`, `full_queue_submits`, `cancel_retry`, `timer_slot`, `wait`, `shutdown_poll`, and the safety
flags `open_close_on_exec`, `accept_close_on_exec` and `send_no_signal`) are described at `GkRingBuilder`.

### When every slot is in use

A ring has `completions` slots, and one is kept for timers. Whatever is open takes one: an operation, and also each multishot entry, for as long as
it runs. If more operations are started than there are slots, the rest wait in line and start in order.

**Which sockets use multishot.** One entry then serves many connections or messages, which saves an entry for each:

| Socket | Multishot |
|---|---|
| `TcpListener`, `UnixListener` | if you turn on `accept_multishot` |
| `UdpSocket` | if you turn on `udp_recv_from_multishot`; off, each receive is an entry of its own |
| a socket given to a [`Pool`](#streams-of-chunks) | always, but for `SqPoll` |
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

use gk_ring_scheduler::{GkRingBuilder, Scheduler};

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

use gk_ring_scheduler::{GkRingBuilder, Scheduler};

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

use gk_ring_core::ring::Handle;
use gk_ring_scheduler::{Extension, GkRingBuilder, Round, Scheduler};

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

`ring.extension()` gives it back to you. The documentation of `Extension` lists which method serves which feature.

## Advanced features

`gk_ring_core::advanced` has a ready-made hook for each. They are plumbing: you keep the memory they point to, and most are started with
the `unsafe` function `Handle::start_entries`.

| Feature | Hooks |
|---|---|
| Multishot: one entry, many completions | `accept_multi`, `recv_multi`, `recv_msg_multi`, `read_multi`, `poll_multi` |
| Buffers the kernel picks | `register_buf_ring`, `recv_bundle`, `recv_multi_bundle` |
| Zero-copy sends | `send_zc`, `send_msg_zc`, `was_copied` |
| A send of several pieces | `send_vectored` (Linux 6.17) |
| Registered buffers and files | `register_buffers`, `read_fixed`, `write_fixed`, `register_files`, `accept_direct`, `open_direct` |
| Chains and time limits | `chain`, `quiet_chain`, `with_timeout` |
| Waking the ring from another thread | `InboxAddress`, `futex_wait` |
| Polling | `SqPoll`, `IoPoll`, as settings |

**A message from another thread**, which also wakes a ring that sleeps:

```rust
use std::{cell::RefCell, io, rc::Rc, thread};

use gk_ring_contracts::completion::{Completion, Completions};
use gk_ring_core::{advanced::InboxAddress, ring::Handle};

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

use gk_ring_contracts::target::AsTarget;
use gk_ring_core::{ring::{Operation, SharedFd}, with_target};
use io_uring::{opcode, squeue::Entry};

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

## Cancelling and errors

**Dropping a future cancels its operation.** The buffer and the file stay alive inside the ring until the kernel is done. A connection
that was accepted, or a file that was opened, in that moment is closed.

Errors of the kernel arrive as they are, with their errno. The crates add only these, and none allocates while a ring runs:

| Error | Means |
|---|---|
| `ErrorKind::NotConnected` | the ring is closed or shuts down |
| `EBUSY` | the submission queue is full, and could not be emptied |
| `ErrorKind::OutOfMemory` | every slot is in use, for what cannot wait in line (`start_entries`, `open_inbox`) |
| `ErrorKind::InvalidInput` | an argument that cannot be right |
| `ErrorKind::Unsupported` | the kernel is too old |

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

**Files.** `read_file` is as fast as a loop of `read_at`: 1.89 against 1.86 GB/s from an NVMe drive, 7.7 against 8.0 GB/s from memory (the
ranges overlap). Several reads at once were not reliably faster, as the kernel reads ahead by itself.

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
- **A Unix datagram must not wait in the kernel.** With `send` or `send_to` of `gk_ring_core::net` a message that finds the peer full arrives
  empty ([a bug of Linux 7.0](docs/KERNEL_BUG.md)). `UnixDatagram` of `gk-ring-streams` avoids it.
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

The tests need a kernel with io_uring. Besides ordinary tests there are random ones (`storm.rs`), and the raw memory code runs under miri.

| Read | For |
|---|---|
| [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) | how it is built, and every measurement |
| [docs/QA.md](docs/QA.md) | why it is built that way |
| [docs/GOTCHAS.md](docs/GOTCHAS.md) | what went wrong, and what prevents it |
| [docs/CHANGELOG.md](docs/CHANGELOG.md) | what changed |
| [AGENTS.md](AGENTS.md) | the rules for working on it |

Licence: MIT or Apache-2.0. The core is ported from the driver of `monoio-gatotkaca-zc`, a fork of ByteDance's Monoio; see
[NOTICE](NOTICE) for all the projects it derives from.
