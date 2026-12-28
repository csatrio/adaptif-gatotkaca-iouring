//! A small io_uring core for one thread, with hooks to plug more into it. Linux 6.13 or newer.
//!
//! - [`ring`]: the ring, the [`Operation`](ring::Operation) trait every operation implements, and the hooks for advanced
//!   features ([`Completions`](ring::Completions), [`Extension`](ring::Extension)).
//! - [`buf`]: the buffers an operation can own.
#![cfg_attr(feature = "fs", doc = "- [`fs`]: operations on files (feature `fs`, on by default).")]
#![cfg_attr(feature = "net", doc = "- [`net`]: operations on sockets (feature `net`, on by default).")]
//!
//! # Example
//!
//! ```
//! # #[cfg(feature = "fs")] {
//! use std::{pin::pin, sync::{Arc, atomic::{AtomicBool, Ordering}}, task::{Context, Poll, Wake, Waker}};
//! use gk_ring_core::{fs, ring::Ring};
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
//! let ring = Ring::new(64)?;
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
//! # }
//! # Ok::<(), std::io::Error>(())
//! ```
//!
//! There is no executor. A [`Ring`](ring::Ring) is driven by whoever owns it, with `submit` and `park`; its futures use
//! standard wakers.

#[cfg(not(target_os = "linux"))]
compile_error!("io_uring exists only on Linux");

#[cfg(feature = "fs")]
pub mod fs;
#[cfg(feature = "net")]
pub mod net;
pub mod ring;

/// The buffers an operation can own.
pub use gk_ring_contracts::buf::{self, BufResult};
/// The crate the entries are built with, in the version this crate uses.
pub use io_uring;

/// The length of a buffer as an entry holds it. A longer buffer is used in part, which is a short read or write.
#[cfg(any(feature = "fs", feature = "net"))]
fn entry_len(len: usize) -> u32 {
    u32::try_from(len).unwrap_or(u32::MAX)
}
