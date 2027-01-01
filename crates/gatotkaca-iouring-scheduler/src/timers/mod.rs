//! Waiting for a time: [`sleep`], and [`timeout`] for a limit on something else.
//!
//! The first argument says who keeps the timer. That is a choice to make each time:
//!
//! | | the ring: its `Handle` | a [`GlobalTimer`] |
//! |---|---|---|
//! | for | limits of what one ring does | a deadline that holds for tasks on several threads |
//! | driven by | the ring itself, when it sleeps and wakes | a thread of its own |
//! | registering one | no lock and no system call | a lock, and a system call if it is the next of all to be due |
//! | when it is due | the task is woken on its own thread | it is woken from the thread of the timer |
//! | works | on the thread of the ring, while that is driven | on every thread, with any executor |
//!
//! Prefer the ring. The sockets of `gatotkaca_iouring_streams::net` keep their time limits there.
//!
//! ```
//! # #[path = "../../../gatotkaca-iouring-core/tests/common/mod.rs"] mod common;
//! use std::{io, time::Duration};
//! use gatotkaca_iouring_core::ring::Handle;
//! use gatotkaca_iouring_scheduler::timers::{Deadline, GlobalTimer, sleep, timeout, timeout_at};
//!
//! /// Every ring that works on it has the same deadline.
//! async fn work(ring: &Handle, global: &GlobalTimer, end: Deadline) -> io::Result<()> {
//!     timeout_at(global, end, async {
//!         // This one is about this ring only.
//!         sleep(ring, Duration::from_millis(2)).await?;
//!         let too_long = sleep(ring, Duration::from_secs(60));
//!         assert!(timeout(ring, Duration::from_millis(2), too_long).await.is_err_and(|error| error.kind() == io::ErrorKind::TimedOut));
//!         Ok(())
//!     })
//!     .await?
//! }
//! # let ring = gatotkaca_iouring_scheduler::Scheduler::new(8)?;
//! # common::block_on(&ring, work(&ring, &GlobalTimer::new()?, Deadline::after(Duration::from_secs(60))))?;
//! # Ok::<(), std::io::Error>(())
//! ```
//!
//! No timer is early. Each is late by up to a tick, the setting `timer_tick`, and by as long as the thread that has to notice it is busy.
//!
//! The timers are those of the crate [`adaptif-gatotkaca-timers`](adaptif_gatotkaca_timers), and so are the traits: whatever implements its
//! [`Timers`] can be waited on here, also a wheel of that crate that you drive yourself. A timer lives inside of its future, so a [`Sleep`]
//! has to be pinned, with `std::pin::pin!` or `Box::pin`.

mod global;
mod poller;
mod ring;
mod sleep;
mod timeout;

/// The crate of the timers, in the version of these.
pub use adaptif_gatotkaca_timers;
pub use adaptif_gatotkaca_timers::contracts::{Deadline, TimerError, TimerFuture, Timers};

pub use self::global::{GlobalTimer, GlobalTimerFuture};
pub(crate) use self::ring::{Bell, Wakeups};
pub use self::sleep::{Sleep, sleep, sleep_until};
pub use self::timeout::{Timeout, timeout, timeout_at};
