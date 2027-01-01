//! The scheduler of a ring: it decides when a [`Ring`](gatotkaca_iouring_core::ring::Ring) of [`gatotkaca_iouring_core`] enters the kernel, whether to try again when the kernel
//! or a queue has no room, how long to sleep, and does what completions leave to do, in the order they came. There is no executor: tasks are woken, not run.
//!
//! # Example
//!
//! ```
//! use std::{pin::pin, sync::{Arc, atomic::{AtomicBool, Ordering}}, task::{Context, Poll, Wake, Waker}};
//! use gatotkaca_iouring_core::fs;
//! use gatotkaca_iouring_scheduler::Scheduler;
//!
//! /// Says that the task can go on.
//! struct Ready(AtomicBool);
//!
//! impl Wake for Ready {
//!     fn wake(self: Arc<Self>) {
//!         self.0.store(true, Ordering::Release);
//!     }
//! }
//!
//! let ring = Scheduler::new(64)?;
//! let mut task = pin!(async {
//!     let file = fs::open(&ring, "Cargo.toml", &fs::OpenOptions::new().read(true)).await?;
//!     let (result, buf) = fs::read_at(&ring, &file, Vec::with_capacity(9), 0).await;
//!     result.map(|_| buf)
//! });
//!
//! // The smallest executor: poll the task when it is woken, else let the ring wait.
//! let ready = Arc::new(Ready(AtomicBool::new(true)));
//! let waker = Waker::from(ready.clone());
//! let text = loop {
//!     if !ready.0.swap(false, Ordering::Acquire) {
//!         ring.park()?;
//!     } else if let Poll::Ready(text) = task.as_mut().poll(&mut Context::from_waker(&waker)) {
//!         break text?;
//!     }
//! };
//! assert_eq!(text, b"[package]");
//! # Ok::<(), std::io::Error>(())
//! ```

mod cancels;
mod extension;
mod idle;
mod line;
mod pending;
mod scheduler;
mod shutdown;
mod submit;
pub mod timers;

#[cfg(test)]
mod tests;

pub use extension::{Entered, Extension, Round};
pub use gatotkaca_iouring_contracts::builder::{GkRingBuilder, IoPoll, SqPoll, TaskRun};
pub use scheduler::Scheduler;
