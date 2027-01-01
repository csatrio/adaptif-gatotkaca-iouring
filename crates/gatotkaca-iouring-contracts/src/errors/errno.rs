//! The errnos that the crates answer themselves.
//!
//! The numbers of Linux, as this crate has no `libc`. `gatotkaca-iouring-core` does not build where they are others.

/// The errno of [`RingError::QueueFull`](super::RingError::QueueFull).
pub const EBUSY: i32 = 16;
/// The errno of [`RingError::AddressFamily`](super::RingError::AddressFamily).
pub const EAFNOSUPPORT: i32 = 97;
/// The errno of [`RingError::WouldBlock`](super::RingError::WouldBlock).
pub const EAGAIN: i32 = 11;
/// The errno of [`RingError::Cancelled`](super::RingError::Cancelled).
pub const ECANCELED: i32 = 125;
