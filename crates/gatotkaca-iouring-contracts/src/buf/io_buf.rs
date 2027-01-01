//! The two traits.

use std::ops::RangeBounds;

use super::{OutOfRange, Slice};

/// A buffer the kernel can read from.
///
/// # Safety
/// `read_ptr` must point to `bytes_init` initialized bytes. The memory must stay at that address and stay valid while the
/// value lives, also when the value is moved, and must not be freed when the value is leaked.
///
/// `By` is for implementations by other crates, see the [module](super).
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
/// `By` is for implementations by other crates, see the [module](super).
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
        Slice::spare(self, begin, end)
    }
}
