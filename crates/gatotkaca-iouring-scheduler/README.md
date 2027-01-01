# gatotkaca-iouring-scheduler

Drives a ring of [`gatotkaca-iouring-core`](https://crates.io/crates/gatotkaca-iouring-core): when to enter the kernel, how
to retry when the kernel or a queue has no room, how long to sleep, what completions leave to do and in which order, and how
long a shutdown waits. Its `timers` module adds `sleep`, `sleep_until`, `timeout`, `timeout_at` and a `GlobalTimer` for
deadlines that hold across threads.

This crate backs the `scheduler` feature of [`adaptif-gatotkaca-iouring`](https://crates.io/crates/adaptif-gatotkaca-iouring),
where it is the module `scheduler`, and the `timers` feature, where its `timers` module is the module `timers`. It is no
executor: it wakes tasks and never polls one. Poll your futures on whatever executor or loop you have, and call `Scheduler`
when nothing is ready.

## Install

Through the one library:

```toml
[dependencies]
adaptif-gatotkaca-iouring = { version = "0.2", default-features = false, features = ["scheduler", "fs"] }
```

Or directly:

```toml
[dependencies]
gatotkaca-iouring-scheduler = "0.2"
```

## What it adds to the ring

| Piece | What it does |
|---|---|
| `submit` | hands over what tasks started, delivers what is done, and does not wait |
| `park`, `park_timeout` | the same, and sleeps in the kernel until a completion or the time is over |
| Retries | makes room in a full queue (`full_queue_submits`), tries again after `EBUSY` and `EAGAIN` while reaping brings something, and passes over `EINTR` |
| Timers | one multishot timer per ring, with `timer_tick` and one slot kept for it (`timer_slot`); the `timers` module builds `sleep`, `timeout` and `GlobalTimer` on them |
| Work queue | runs what completions leave to do, in the order they came; a panic in one piece leaves the others for the next call |
| Shutdown | cancels what is in flight and waits up to `shutdown_wait` for the kernel; whoever is still waiting is woken after that |
| `Extension` | code at fixed points of the scheduler, for what an advanced feature needs for the whole ring |

Every size, time and limit is a field of `GkRingBuilder`, re-exported here and documented in `gatotkaca-iouring-contracts`.
Two extensions combine as a tuple; `Rc<dyn Extension>` chooses one at run time. An extension left at its defaults costs
nothing.

## Example

A whole loop with the smallest executor: poll the task when it is woken, else let the ring wait. The example reads
`Cargo.toml` from the current directory.

```rust
use std::{
    pin::pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    task::{Context, Poll, Wake, Waker},
};

use adaptif_gatotkaca_iouring::{fs, scheduler::Scheduler};

/// Says that the task can go on.
struct Ready(AtomicBool);

impl Wake for Ready {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

fn main() -> std::io::Result<()> {
    let ring = Scheduler::new(64)?;
    let mut task = pin!(async {
        let file = fs::open(&ring, "Cargo.toml", &fs::OpenOptions::new().read(true)).await?;
        let (result, buf) = fs::read_at(&ring, &file, Vec::with_capacity(9), 0).await;
        result.map(|_| buf)
    });

    let ready = Arc::new(Ready(AtomicBool::new(true)));
    let waker = Waker::from(ready.clone());
    let text = loop {
        if !ready.0.swap(false, Ordering::Acquire) {
            ring.park()?;
        } else if let Poll::Ready(text) = task.as_mut().poll(&mut Context::from_waker(&waker)) {
            break text?;
        }
    };
    assert_eq!(text, b"[package]");
    Ok(())
}
```

A `Scheduler` can be passed wherever a `&Handle` is asked for, so tasks keep a cheap `Handle` of their own. Never wait
with `std::thread::sleep` on the thread of a ring: it sleeps over completions. Use `park_timeout`.

## Extensions

An `Extension` runs at fixed points around the kernel and the rounds of work: it can change the settings before the ring is
built, attach state, start entries before an enter, limit a sleep, wake tasks after a reap, or hold the shutdown for writes
that must finish. See the documentation of `Extension` for each hook and for which advanced feature belongs there.

## Requirements

Linux 6.13 or newer and Rust 1.100. See the
[repository README](https://github.com/csatrio/adaptif-gatotkaca-iouring#readme) for the whole library.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/csatrio/adaptif-gatotkaca-iouring/blob/main/LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](https://github.com/csatrio/adaptif-gatotkaca-iouring/blob/main/LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.
