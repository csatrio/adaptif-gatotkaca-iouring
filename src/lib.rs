//! A small io_uring core for one thread, with hooks to plug more into it. Linux 6.13 or newer.
//!
//! - [`ring`]: the ring, the [`Operation`](ring::Operation) trait every operation implements, and the hooks for advanced
//!   features ([`Completions`](ring::Completions), [`Extension`](ring::Extension)).
//! - [`buf`]: the buffers an operation can own.
//!
//! There is no executor. A [`Ring`](ring::Ring) is driven by whoever owns it, with `submit` and `park`; its futures use
//! standard wakers.

#[cfg(not(target_os = "linux"))]
compile_error!("io_uring exists only on Linux");

pub mod buf;
pub mod ring;

/// The crate the entries are built with, in the version this crate uses.
pub use io_uring;
