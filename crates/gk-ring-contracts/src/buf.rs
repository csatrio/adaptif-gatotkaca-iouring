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
//! use gk_ring_contracts::buf::IoBuf;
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
//! for that type. For `bytes` it exists: the crate `gk-ring-bytes`. The buffers of the standard library are implemented here,
//! with `By` left at `()`.

use std::{
    fmt, io,
    marker::PhantomData,
    ops::{Bound, RangeBounds},
    rc::Rc,
    sync::Arc,
};

use crate::errors::RingError;

/// A result and the buffer the operation used, which comes back in every case.
pub type BufResult<T, B> = (io::Result<T>, B);

/// A buffer the kernel can read from.
///
/// # Safety
/// `read_ptr` must point to `bytes_init` initialized bytes. The memory must stay at that address and stay valid while the
/// value lives, also when the value is moved, and must not be freed when the value is leaked.
///
/// `By` is for implementations by other crates, see the [module](self).
pub unsafe trait IoBuf<By = ()>: Unpin + 'static {
    /// The first byte.
    fn read_ptr(&self) -> *const u8;

    /// How many bytes are initialized.
    fn bytes_init(&self) -> usize;

    /// The part `range` of the initialized bytes, as a buffer of its own.
    ///
    /// If the range is not inside the initialized bytes, the error hands the buffer back.
    fn into_slice(self, range: impl RangeBounds<usize>) -> Result<Slice<Self, By>, OutOfRange<Self>>
    where
        Self: Sized,
    {
        let init = self.bytes_init();
        Slice::new(self, range, init, init)
    }
}

/// A buffer the kernel can write to.
///
/// # Safety
/// `write_ptr` must point to `bytes_total` writable bytes, with the same promises about the address as [`IoBuf`]. It must be
/// usable for all of them, not only for the initialized ones.
///
/// `By` is for implementations by other crates, see the [module](self).
pub unsafe trait IoBufMut<By = ()>: Unpin + 'static {
    /// The first byte.
    fn write_ptr(&mut self) -> *mut u8;

    /// How many bytes fit, the uninitialized ones included.
    fn bytes_total(&mut self) -> usize;

    /// Tell the buffer that its first `len` bytes are what it now holds.
    ///
    /// # Safety
    /// The first `len` bytes must be initialized, and `len` must be at most `bytes_total`.
    unsafe fn set_init(&mut self, len: usize);

    /// The part `range` of the whole room, as a buffer of its own. It may reach past the initialized bytes, but not start
    /// past them. `into_slice_mut(len..)` appends: what is received goes behind the `len` bytes that are there.
    ///
    /// A full buffer has no rest: receiving into no room returns 0, which looks like the end. Reserve first.
    ///
    /// If the range starts past the initialized bytes or ends past the room, the error hands the buffer back.
    fn into_slice_mut(mut self, range: impl RangeBounds<usize>) -> Result<Slice<Self, By>, OutOfRange<Self>>
    where
        Self: Sized + IoBuf<By>,
    {
        let (init, total) = (self.bytes_init(), self.bytes_total());
        Slice::new(self, range, init, total)
    }

    /// The room behind the initialized bytes, as a buffer of its own: what is received goes there, and
    /// [`into_inner`](Slice::into_inner) has the old and the new. The same as `into_slice_mut(len..)`, which here cannot fail.
    ///
    /// As there, a full buffer has none: reserve first.
    fn into_spare(mut self) -> Slice<Self, By>
    where
        Self: Sized + IoBuf<By>,
    {
        let (begin, end) = (self.bytes_init(), self.bytes_total());
        // Not below `begin`, whatever the two say: then there is no room.
        Slice { buf: self, begin, end: end.max(begin), by: PhantomData }
    }
}

/// A part of a buffer, see [`IoBuf::into_slice`] and [`IoBufMut::into_slice_mut`].
pub struct Slice<T, By = ()> {
    buf: T,
    begin: usize,
    end: usize,
    /// The implementation the bounds were checked with, and the only one that may use them.
    by: PhantomData<fn() -> By>,
}

impl<T: fmt::Debug, By> fmt::Debug for Slice<T, By> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Slice").field("buf", &self.buf).field("begin", &self.begin).field("end", &self.end).finish()
    }
}

impl<T, By> Slice<T, By> {
    fn new(buf: T, range: impl RangeBounds<usize>, init: usize, total: usize) -> Result<Self, OutOfRange<T>> {
        // `saturating_add`: no buffer has `usize::MAX` bytes, so that is out of range too.
        let begin = match range.start_bound() {
            Bound::Included(&n) => n,
            Bound::Excluded(&n) => n.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(&n) => n.saturating_add(1),
            Bound::Excluded(&n) => n,
            Bound::Unbounded => total,
        };
        if begin <= end && begin <= init && end <= total {
            Ok(Self { buf, begin, end, by: PhantomData })
        } else {
            Err(OutOfRange { buf, begin, end, init, total })
        }
    }

    /// The whole buffer again.
    pub fn into_inner(self) -> T {
        self.buf
    }
}

/// The range given to [`IoBuf::into_slice`] or [`IoBufMut::into_slice_mut`] does not fit the buffer, which is in here.
///
/// It turns into an [`io::Error`] of the kind `InvalidInput`, which drops the buffer and the text.
pub struct OutOfRange<T> {
    buf: T,
    begin: usize,
    end: usize,
    init: usize,
    total: usize,
}

impl<T> OutOfRange<T> {
    /// The buffer, as it was.
    pub fn into_inner(self) -> T {
        self.buf
    }
}

impl<T> fmt::Display for OutOfRange<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { begin, end, init, total, .. } = self;
        write!(f, "the range {begin}..{end} does not fit a buffer of {total} bytes, {init} of them initialized")
    }
}

/// Without the buffer, so that an error can be shown whatever the buffer is.
impl<T> fmt::Debug for OutOfRange<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "OutOfRange({self})")
    }
}

impl<T> std::error::Error for OutOfRange<T> {}

impl<T> From<OutOfRange<T>> for io::Error {
    fn from(_: OutOfRange<T>) -> Self {
        RingError::InvalidArgument.into()
    }
}

// SAFETY: the bytes are those of `buf` from `begin`, which `new` checked to be initialized; the length is cut to what is
// initialized now. The address is as stable as that of `buf`.
unsafe impl<T: IoBuf<By>, By: 'static> IoBuf<By> for Slice<T, By> {
    fn read_ptr(&self) -> *const u8 {
        self.buf.read_ptr().wrapping_add(self.begin)
    }

    fn bytes_init(&self) -> usize {
        self.buf.bytes_init().min(self.end).saturating_sub(self.begin)
    }
}

// SAFETY: `begin..end` is inside the room of `buf` (checked by `new`; the room of a buffer does not shrink while it is
// owned here).
unsafe impl<T: IoBufMut<By>, By: 'static> IoBufMut<By> for Slice<T, By> {
    fn write_ptr(&mut self) -> *mut u8 {
        self.buf.write_ptr().wrapping_add(self.begin)
    }

    fn bytes_total(&mut self) -> usize {
        self.end - self.begin
    }

    unsafe fn set_init(&mut self, len: usize) {
        // SAFETY: the bytes before `begin` were initialized when the slice was made, the next `len` are by the caller's
        // promise.
        unsafe { self.buf.set_init(self.begin + len) }
    }
}

macro_rules! impl_io_buf {
    ($($(#[$note:meta])* [$($generics:tt)*] $ty:ty),* $(,)?) => {$(
        $(#[$note])*
        // SAFETY: the bytes are on the heap or static, so moving the value does not move them, leaking it does not free
        // them, and a shared one cannot be written to while this handle exists.
        unsafe impl<$($generics)*> IoBuf for $ty {
            fn read_ptr(&self) -> *const u8 {
                self.as_ptr()
            }

            fn bytes_init(&self) -> usize {
                self.len()
            }
        }
    )*};
}

impl_io_buf! {
    [] Vec<u8>,
    [] Box<[u8]>,
    [const N: usize] Box<[u8; N]>,
    [] &'static [u8],
    [const N: usize] &'static [u8; N],
    [] &'static str,
    [] Rc<[u8]>,
    [] Arc<[u8]>,
}

// SAFETY: the room of a `Vec` is its heap allocation of `capacity` bytes.
unsafe impl IoBufMut for Vec<u8> {
    fn write_ptr(&mut self) -> *mut u8 {
        self.as_mut_ptr()
    }

    fn bytes_total(&mut self) -> usize {
        self.capacity()
    }

    unsafe fn set_init(&mut self, len: usize) {
        // SAFETY: the caller promises `len` initialized bytes inside the capacity.
        unsafe { self.set_len(len) }
    }
}

// SAFETY: the bytes are on the heap and always initialized.
unsafe impl IoBufMut for Box<[u8]> {
    fn write_ptr(&mut self) -> *mut u8 {
        self.as_mut_ptr()
    }

    fn bytes_total(&mut self) -> usize {
        self.len()
    }

    unsafe fn set_init(&mut self, _len: usize) {}
}

// SAFETY: the bytes are on the heap and always initialized.
unsafe impl<const N: usize> IoBufMut for Box<[u8; N]> {
    fn write_ptr(&mut self) -> *mut u8 {
        self.as_mut_ptr()
    }

    fn bytes_total(&mut self) -> usize {
        N
    }

    unsafe fn set_init(&mut self, _len: usize) {}
}

#[cfg(test)]
mod tests {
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
