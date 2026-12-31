//! io_uring for Rust: one ring for one thread, with no hidden runtime.
//!
//! This crate is the one to depend on. It has no code of its own: each Cargo feature brings one part in, as a module of this crate, and
//! what is not asked for is not compiled. All features are on by default; with `default-features = false`, name the ones to have.
//!
//! | Feature | Module | Holds | Brings in |
//! |---|---|---|---|
//! | `contracts` | `contracts` | the traits and plain data the others share: buffers, settings, errors, socket options | |
//! | `ring` | `ring`, `advanced`, `io_uring`, `with_target!` | the ring, the hooks for operations and advanced features, and the `io-uring` crate | `contracts` |
//! | `fs` | `fs` | the operations on files | `ring` |
//! | `net` | `net` | the operations on sockets | `ring` |
//! | `scheduler` | `scheduler` | what drives a ring: `Scheduler`, `Extension` | `ring` |
//! | `bytes` | `bytes`, `ring_bytes` | the `bytes` crate, with `Bytes` and `BytesMut` as buffers of the ring | `contracts` |
//! | `timers` | `timers` | `sleep` and `timeout`, on a ring or on a `GlobalTimer` | `contracts` |
//! | `streams` | `streams` | the sockets of the standard library; files and sockets as streams of chunks | `fs`, `net`, `bytes`, `timers` |
//! | `utils` | `utils` | `GkRingArc` | |
//! | `timer-wheel` | `timer_wheel` | the timer wheel, as data | |
//!
//! A ring that somebody drives is `ring` with `scheduler`. The README has an example for each part.

// Central on purpose: every feature is gated here and nowhere else in this crate, one `cfg` for each module.

/// The traits and plain data that the other parts share: buffers, settings, errors, the options of sockets.
#[cfg(feature = "contracts")]
pub use gk_ring_contracts as contracts;
/// The hooks for advanced features of the kernel.
#[cfg(feature = "ring")]
pub use gk_ring_core::advanced;
/// The operations on files.
#[cfg(feature = "fs")]
pub use gk_ring_core::fs;
/// The operations on sockets.
#[cfg(feature = "net")]
pub use gk_ring_core::net;
/// The ring, with its operation trait.
#[cfg(feature = "ring")]
pub use gk_ring_core::ring;
/// What drives a ring: when to enter the kernel, how long to sleep, shutting down.
#[cfg(feature = "scheduler")]
pub use gk_ring_scheduler as scheduler;
/// The sockets of the standard library, and files and sockets as streams of chunks.
#[cfg(feature = "streams")]
pub use gk_ring_streams as streams;
/// The crate `bytes`, in the version of the buffers.
#[cfg(feature = "bytes")]
pub use gk_ring_streams::bytes;
/// What makes `Bytes` and `BytesMut` buffers of the ring.
#[cfg(feature = "bytes")]
pub use gk_ring_streams::ring_bytes;
/// `sleep` and `timeout`.
#[cfg(feature = "timers")]
pub use gk_ring_timers as timers;
/// `GkRingArc`, a smaller `Arc`.
#[cfg(feature = "utils")]
pub use gk_ring_utils as utils;
/// The timer wheel under the timers.
#[cfg(feature = "timer-wheel")]
pub use gk_timer_wheel as timer_wheel;
/// The crate `io-uring`, in the version of the ring: an operation of your own builds its entry with it.
#[cfg(feature = "ring")]
pub use io_uring;

/// Build an entry for a `Target`: `with_target!(file.target(), |fd| opcode::Read::new(fd, ptr, len).build())`.
///
/// `fd` is an `io_uring::types::Fd` or an `io_uring::types::Fixed`, which an opcode takes both.
// The same as the macro of `gk-ring-core`, which names `gk_ring_contracts` and `io_uring` as crates of its caller. Who depends on this
// crate alone has neither, so this one names them through `$crate`.
#[cfg(feature = "ring")]
#[macro_export]
macro_rules! with_target {
    ($target:expr, |$fd:ident| $entry:expr) => {
        match $target {
            $crate::contracts::target::Target::Fd(raw) => {
                let $fd = $crate::io_uring::types::Fd(raw);
                $entry
            }
            $crate::contracts::target::Target::Fixed(slot) => {
                let $fd = $crate::io_uring::types::Fixed(slot);
                $entry
            }
        }
    };
}

/// The examples of the README, which use this crate with all its features.
#[cfg(all(doctest, feature = "streams", feature = "scheduler", feature = "utils", feature = "timer-wheel"))]
#[doc = include_str!("../../../README.md")]
struct Readme;
