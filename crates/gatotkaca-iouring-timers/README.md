# gatotkaca-iouring-timers

Waiting for a time: `sleep`, `sleep_until`, `timeout` and `timeout_at`, on the timers of a ring or on those of a thread that
many rings share.

This crate backs the `timers` feature of [`adaptif-gatotkaca-iouring`](https://crates.io/crates/adaptif-gatotkaca-iouring),
where it is the module `timers`. The timers themselves are those of
[`adaptif-gatotkaca-timers`](https://crates.io/crates/adaptif-gatotkaca-timers), which this crate re-exports together with
`Deadline`, `TimerError`, `TimerFuture` and `Timers`.

## Install

Through the one library:

```toml
[dependencies]
adaptif-gatotkaca-iouring = { version = "0.2", default-features = false, features = ["timers"] }
```

To wait on the timers of a ring, enable the `ring` feature as well. Or directly:

```toml
[dependencies]
gatotkaca-iouring-timers = "0.2"
```

## Which timers

The first argument of `sleep`, `sleep_until`, `timeout` and `timeout_at` says who keeps the timer. That is a choice to make
each time; there is no default and no global instance.

| | The ring: its `Handle` | A `GlobalTimer` |
|---|---|---|
| For | limits of what one ring does | a deadline that holds for tasks on several threads |
| Driven by | the ring itself, when it sleeps and wakes | a thread of its own |
| Registering one | no lock and no system call | a lock, and a system call if it is the next of all to be due |
| When it is due | the task is woken on its own thread | it is woken from the thread of the timer |
| Works | on the thread of the ring, while that is driven | on every thread, with any executor |

Prefer the ring. The sockets of `gatotkaca-iouring-streams::net` keep their time limits there.

## Example

```rust
use std::{io, time::Duration};
use adaptif_gatotkaca_iouring::{
    ring::Handle,
    timers::{Deadline, GlobalTimer, sleep, timeout_at},
};

/// Every ring that works on it has the same deadline.
async fn work(ring: &Handle, global: &GlobalTimer, end: Deadline) -> io::Result<()> {
    timeout_at(global, end, async {
        loop {
            // This one is about this ring only.
            sleep(ring, Duration::from_millis(100)).await?;
        }
    })
    .await?
}
```

Make one `GlobalTimer::new()` and give each thread a clone; the timer thread ends with the last handle. An end is a
`Deadline` or an `Instant`: `Deadline::after(time)`, `Deadline::At(instant)` or `Deadline::Never`. When the time of
`timeout` or `timeout_at` is over, the result is an error of the kind `TimedOut`, and the future inside is dropped.

- A timer is never early, and late by up to a tick: the setting `timer_tick`, 1 ms by default, and by as long as the
  thread that notices it is busy.
- A `Sleep` is pinned, because its timer lives inside it. `.await` sees to that; to poll by hand or call `reset`, keep it with
  `std::pin::pin!` or `Box::pin`.
- `Sleep::reset` moves a timer for next to nothing: the way to have a limit that begins anew whenever something happens. Do
  not hold anything across it that the waker takes.
- For a socket, `set_read_timeout` is still better than `timeout`: it loses no data.
- The timers of a ring take no slot beyond the one slot the ring keeps for its timer (`timer_slot`).

## Requirements

Linux 6.13 or newer and Rust 1.100. See the
[repository README](https://github.com/csatrio/adaptif-gatotkaca-iouring#readme) for the whole library.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](https://github.com/csatrio/adaptif-gatotkaca-iouring/blob/main/LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](https://github.com/csatrio/adaptif-gatotkaca-iouring/blob/main/LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.
