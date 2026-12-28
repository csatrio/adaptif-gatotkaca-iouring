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
//! use adaptif_gatotkaca_iouring::{fs, ring::Ring};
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

pub mod buf;
#[cfg(feature = "fs")]
pub mod fs;
#[cfg(feature = "net")]
pub mod net;
pub mod ring;

/// The crate the entries are built with, in the version this crate uses.
pub use io_uring;

/// A result and the buffer the operation used, which comes back in every case.
pub type BufResult<T, B> = (std::io::Result<T>, B);
