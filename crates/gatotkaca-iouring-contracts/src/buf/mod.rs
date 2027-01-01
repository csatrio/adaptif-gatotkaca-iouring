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
mod slice;
mod standard;

use std::io;

pub use self::{
    io_buf::{IoBuf, IoBufMut},
    slice::{OutOfRange, Slice},
};

/// A result and the buffer the operation used, which comes back in every case.
pub type BufResult<T, B> = (io::Result<T>, B);

#[cfg(test)]
mod tests {
    use std::ops::Bound;

    use super::*;

    /// Write `bytes` the way the kernel would.
    fn fill(buf: &mut impl IoBufMut, bytes: &[u8]) {
        assert!(bytes.len() <= buf.bytes_total());
        // SAFETY: the buffer has room for `bytes` (checked), and they are initialized after the copy.
        unsafe {
            buf.write_ptr().copy_from_nonoverlapping(bytes.as_ptr(), bytes.len());
            buf.set_init(bytes.len());
        }
    }

    fn bytes(buf: &impl IoBuf) -> &[u8] {
        // SAFETY: the contract of `IoBuf`.
        unsafe { std::slice::from_raw_parts(buf.read_ptr(), buf.bytes_init()) }
    }

    #[test]
    fn slice_reads_only_its_range() -> io::Result<()> {
        let part = b"hello world".to_vec().into_slice(6..=8)?;
        assert_eq!(bytes(&part), b"wor");
        assert_eq!(bytes(&part.into_slice(1..)?), b"or");
        assert_eq!(bytes(&"abc".into_slice(3..)?), b"");
        Ok(())
    }

    #[test]
    fn a_vec_is_filled_up_to_its_capacity_and_takes_the_new_length() -> io::Result<()> {
        let mut buf = Vec::with_capacity(8);
        buf.extend_from_slice(b"12345");
        fill(&mut buf, b"abc");
        assert_eq!(buf, b"abc");
        let total = buf.capacity();
        let mut tail = buf.into_slice_mut(3..)?;
        assert_eq!(tail.bytes_total(), total - 3);
        fill(&mut tail, b"def");
        assert_eq!(tail.into_inner(), b"abcdef");
        let mut spare = b"abc".to_vec().into_spare();
        assert_eq!(spare.bytes_total(), 0, "a full buffer has no room");
        fill(&mut spare, b"");
        let mut buf = spare.into_inner();
        buf.reserve(8);
        let mut spare = buf.into_spare();
        fill(&mut spare, b"def");
        assert_eq!(spare.into_inner(), b"abcdef");
        Ok(())
    }

    #[test]
    fn a_boxed_slice_keeps_its_length() {
        let mut buf = vec![0u8; 4].into_boxed_slice();
        fill(&mut buf, b"xy");
        assert_eq!(&buf[..], b"xy\0\0");
    }

    /// What a refused range says, and the buffer it hands back.
    fn refused<T>(slice: Result<Slice<T>, OutOfRange<T>>) -> Option<(String, T)> {
        slice.err().map(|error| (error.to_string(), error.into_inner()))
    }

    #[test]
    fn a_range_that_does_not_fit_hands_the_buffer_back() {
        let ab = || {
            let mut buf = Vec::with_capacity(8);
            buf.extend_from_slice(b"ab");
            buf
        };
        let total = ab().capacity();
        let says = |begin: usize, end: usize, total: usize| {
            let text = format!("the range {begin}..{end} does not fit a buffer of {total} bytes, 2 of them initialized");
            Some((text, b"ab".to_vec()))
        };
        assert_eq!(refused(ab().into_slice_mut(3..)), says(3, total, total), "it would skip uninitialized bytes");
        assert_eq!(refused(ab().into_slice_mut(..=total)), says(0, total + 1, total), "past the room");
        assert_eq!(refused(ab().into_slice(..3)), says(0, 3, 2), "past the initialized bytes");
        #[expect(clippy::reversed_empty_ranges, reason = "it is what is tested")]
        let backwards = ab().into_slice(2..1);
        assert_eq!(refused(backwards), says(2, 1, 2));
        // One more than these is no number.
        assert_eq!(refused(ab().into_slice(..=usize::MAX)), says(0, usize::MAX, 2));
        let behind = (Bound::Excluded(usize::MAX), Bound::Unbounded);
        assert_eq!(refused(ab().into_slice(behind)), says(usize::MAX, 2, 2));
    }

    #[test]
    fn a_range_that_does_not_fit_is_an_invalid_input() {
        let error = "abc".into_slice(4..).err().map(io::Error::from);
        assert_eq!(error.map(|error| error.kind()), Some(io::ErrorKind::InvalidInput));
    }
}
