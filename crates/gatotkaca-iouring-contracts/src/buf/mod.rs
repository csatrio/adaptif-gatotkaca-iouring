//! Buffers that an operation can own while the kernel uses them.
//!
//! The kernel reads or writes a buffer after the call that started the operation returned, so an operation takes the
//! buffer by value and hands it back with the result.
//!
//! # Buffers of another crate
//!
//! [`IoBuf`] and [`IoBufMut`] can be implemented for a type of a third crate, such as `bytes::BytesMut`, by whoever wants to
//! use it here. Rust allows that for a trait of this crate only if a type of the implementing crate takes part, so the
//! traits have the parameter `By`: put a type of your own there.
//!
//! ```
//! use gatotkaca_iouring_contracts::buf::IoBuf;
//! # mod bytes { pub struct Bytes(pub Vec<u8>); impl std::ops::Deref for Bytes { type Target = [u8]; fn deref(&self) -> &[u8] { &self.0 } } }
//!
//! /// Whose implementation it is. It has no other use.
//! enum Mine {}
//!
//! // SAFETY: the bytes are on the heap and nobody changes them.
//! unsafe impl IoBuf<Mine> for bytes::Bytes {
//!     fn read_ptr(&self) -> *const u8 {
//!         self.as_ptr()
//!     }
//!
//!     fn bytes_init(&self) -> usize {
//!         self.len()
//!     }
//! }
//! ```
//!
//! A caller does not see it: `send(&ring, &socket, bytes, 0)` finds the implementation by itself, as long as there is one
//! for that type. For `bytes` it exists: the module `ring_bytes` of `gatotkaca-iouring-streams`. The buffers of the standard library are implemented here,
//! with `By` left at `()`.

mod io_buf;
mod result;
mod slice;
mod standard;

#[cfg(test)]
mod tests;

pub use self::{
    io_buf::{IoBuf, IoBufMut},
    result::BufResult,
    slice::{OutOfRange, Slice},
};
