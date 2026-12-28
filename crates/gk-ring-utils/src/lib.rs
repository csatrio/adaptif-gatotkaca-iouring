//! Building blocks shared by the `gk-ring` crates. Only the standard library.
//!
//! - [`GkRingArc`]: a pointer to a value that counts its own owners, declared with [`gk_ring_arc_struct!`] and made with
//!   [`gk_ring_arc!`].

mod arc;

pub use arc::{GkRingArc, GkRingCount, Intrusive};
