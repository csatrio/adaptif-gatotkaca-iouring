//! A part of a buffer.

use std::{
    fmt, io,
    marker::PhantomData,
    ops::{Bound, RangeBounds},
};

use super::{IoBuf, IoBufMut};
use crate::errors::RingError;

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
    pub(super) fn new(buf: T, range: impl RangeBounds<usize>, init: usize, total: usize) -> Result<Self, OutOfRange<T>> {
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

    /// The room from `begin`, the end of what is initialized, to `end`.
    pub(super) fn spare(buf: T, begin: usize, end: usize) -> Self {
        // Not below `begin`, whatever the two say: then there is no room.
        Self { buf, begin, end: end.max(begin), by: PhantomData }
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
