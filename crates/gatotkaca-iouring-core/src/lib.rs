//! A small io_uring core for one thread, with hooks to plug more into it. Linux 6.13 or newer.
//!
//! - [`ring`]: the ring, the [`Operation`](ring::Operation) trait every operation implements, and the hooks for advanced
//!   features ([`Completions`](gatotkaca_iouring_contracts::completion::Completions)) and for a scheduler
//!   ([`WorkQueue`](gatotkaca_iouring_contracts::work::WorkQueue)).
//! - [`advanced`]: the hooks for multishot, zero-copy, registered buffers and files, chains and messages, each there only
//!   if the kernel has the feature.
#![cfg_attr(feature = "fs", doc = "- [`fs`]: operations on files (feature `fs`, on by default).")]
#![cfg_attr(feature = "net", doc = "- [`net`]: operations on sockets (feature `net`, on by default).")]
//!
//! The traits and the plain data it works with, such as the buffers and the settings, are in `gatotkaca-iouring-contracts`, and the entries in `io-uring`.
//! Nothing of either is named again here: who uses them depends on them.
//!
//! # Example
//!
//! The core schedules nothing: when to enter the kernel, how long to sleep and when to do the work of completions is for a
//! scheduler. `gatotkaca-iouring-scheduler` is one, and has an example with a whole program. This is one round by hand:
//!
//! ```
//! # #[cfg(feature = "fs")] {
//! use std::{cell::RefCell, pin::Pin, rc::Rc, task::{Context, Poll, Waker}, time::Duration};
//! use gatotkaca_iouring_contracts::{builder::GkRingBuilder, work::{Wait, Work, WorkQueue}};
//! use gatotkaca_iouring_core::{fs, ring::Ring};
//!
//! /// Keeps what completions leave to do.
//! #[derive(Default)]
//! struct Later(RefCell<Vec<Work>>);
//!
//! impl WorkQueue for Later {
//!     fn push(&self, work: Work) {
//!         self.0.borrow_mut().push(work);
//!     }
//! }
//!
//! let later = Rc::new(Later::default());
//! let ring = Ring::build(&GkRingBuilder::new(), later.clone())?;
//! let mut open = fs::open(&ring, "Cargo.toml", &fs::OpenOptions::new().read(true));
//! ring.submit_and_wait(Wait::default(), Duration::MAX)?;
//! ring.reap();
//! for work in later.0.take() {
//!     work.run(|waker, _result| waker.wake());
//! }
//! let Poll::Ready(file) = Pin::new(&mut open).poll(&mut Context::from_waker(Waker::noop())) else { panic!("not done") };
//! file?;
//! # }
//! # Ok::<(), std::io::Error>(())
//! ```

#[cfg(not(target_os = "linux"))]
compile_error!("io_uring exists only on Linux");

pub mod advanced;
#[cfg(feature = "fs")]
pub mod fs;
#[cfg(feature = "net")]
pub mod net;
pub mod ring;

/// `flags` with the safety flag `safety`, if the settings of the ring want it. If not, the caller's own flags stand.
#[cfg(any(feature = "fs", feature = "net", kernel = "5.19"))]
fn with_safety(flags: i32, safety: i32, wanted: bool) -> i32 {
    if wanted { flags | safety } else { flags }
}

/// The flags of a send, with `MSG_NOSIGNAL` as the settings want it.
#[cfg(any(feature = "net", kernel = "6.0"))]
fn send_flags(ring: &ring::Handle, flags: i32) -> i32 {
    with_safety(flags, libc::MSG_NOSIGNAL, ring.settings().send_no_signal)
}

/// The length of a buffer as an entry holds it. A longer buffer is used in part, which is a short read or write.
#[cfg(any(feature = "fs", feature = "net"))]
fn entry_len(len: usize) -> u32 {
    // UNWRAP: does not panic. A length that does not fit is cut, as said above.
    u32::try_from(len).unwrap_or(u32::MAX)
}
