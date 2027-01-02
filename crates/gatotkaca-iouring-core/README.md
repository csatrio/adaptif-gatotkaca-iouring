# gatotkaca-iouring-core

A small io_uring core for one thread, with hooks to plug operations and advanced features into it. It queues entries, enters
the kernel when told, takes completions off, keeps the table of what is in flight, and closes. Linux 6.13 or newer.

This crate backs the `ring` feature of [`adaptif-gatotkaca-iouring`](https://crates.io/crates/adaptif-gatotkaca-iouring),
where its `ring` and `advanced` modules are re-exported and its `fs` and `net` operations are gated as features of the same
name. Most programs depend on that one library. Depend on this crate directly to build a scheduler, an executor or another
layer on the ring.

## Install

Through the one library:

```toml
[dependencies]
adaptif-gatotkaca-iouring = { version = "0.2", default-features = false, features = ["ring", "fs", "net"] }
```

Or directly, with `fs` and `net` on by default:

```toml
[dependencies]
gatotkaca-iouring-core = "0.2"
```

## What is in it

| Module | Holds |
|---|---|
| `ring` | `Ring`, `Handle`, the `Operation` trait every operation implements, `Op`, `SharedFd`, and the hooks for a scheduler and for the advanced features |
| `advanced` | ready-made entries and registrations for multishot, zero-copy, registered buffers and files, buffer rings, chains, inboxes, `Alarm` and `futex_wait`; a hook exists only if the kernel has the feature |
| `fs` | the operations on files: `open`, `read_at`, `read`, `write_at`, `write`, `read_vectored`, `write_vectored`, `fsync`, `fdatasync`, `ftruncate`, `statx` and `statx_path` (feature `fs`, on by default) |
| `net` | the operations on sockets: `accept`, `connect`, `recv`, `send`, `recv_from`, `send_to`, `recv_vectored` and `send_vectored` (feature `net`, on by default) |

The traits and plain data the core works with are in `gatotkaca-iouring-contracts`, and the entries in `io-uring`. Nothing of
either is named again here. For a program that runs on another kernel, set `GK_RING_KERNEL` to the oldest version it has to
run on, such as `GK_RING_KERNEL=6.13`, when building: the hooks of newer kernels are left out.

## What it does not do

- **No scheduling.** The core does not decide when to enter the kernel, how long to sleep, or in which order to run the work
  of completions. Every method of `Ring` does one step and returns. Those decisions belong to `gatotkaca-iouring-scheduler`,
  which implements `WorkQueue` from the contracts; you can write your own as well.
- **No retries.** A call submits or reaps once and reports what the kernel answered, `EINTR` too. Making room in a full
  queue and trying again are the scheduler's.
- **No executor.** Operations are futures that use standard wakers. The core wakes tasks; it never polls them.

An operation takes its buffer and its file by value and hands them back with the result. They stay valid until the kernel is
done, also if the future is dropped. Every size, time and limit is a field of `GkRingBuilder` from the contracts.

## Example

A ring driven by hand, without a scheduler. The example reads `Cargo.toml` from the current directory.

```rust
use std::{
    cell::RefCell,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
    time::Duration,
};

use adaptif_gatotkaca_iouring::{
    contracts::{
        builder::GkRingBuilder,
        work::{Wait, Work, WorkQueue},
    },
    fs,
    ring::Ring,
};

/// Keeps what completions leave to do.
#[derive(Default)]
struct Later(RefCell<Vec<Work>>);

impl WorkQueue for Later {
    fn push(&self, work: Work) {
        self.0.borrow_mut().push(work);
    }
}

fn main() -> std::io::Result<()> {
    let later = Rc::new(Later::default());
    let ring = Ring::build(&GkRingBuilder::new(), later.clone())?;
    let mut open = fs::open(&ring, "Cargo.toml", &fs::OpenOptions::new().read(true));
    ring.submit_and_wait(Wait::default(), Duration::MAX)?;
    ring.reap();
    for work in later.0.take() {
        work.run(|waker, _result| waker.wake());
    }
    let Poll::Ready(file) = Pin::new(&mut open).poll(&mut Context::from_waker(Waker::noop())) else {
        panic!("not done");
    };
    file?;
    Ok(())
}
```

With the scheduler, the same program is a few calls of `Scheduler::submit` and `Scheduler::park`; see
`gatotkaca-iouring-scheduler`.

## Requirements

Linux 6.13 or newer and Rust 1.100. The `advanced` hooks follow the kernel that builds the crate, or `GK_RING_KERNEL` when
that is set.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/csatrio/adaptif-gatotkaca-iouring/blob/main/LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](https://github.com/csatrio/adaptif-gatotkaca-iouring/blob/main/LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option. The ring grew out of the io_uring driver of Monoio; see the
[repository README](https://github.com/csatrio/adaptif-gatotkaca-iouring#readme) for credits and the whole library.
