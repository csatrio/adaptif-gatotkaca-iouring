//! The buffers of the [`bytes`] crate for the gatotkaca-iouring crates: a [`Bytes`] can be sent, and a [`BytesMut`] received into, without
//! a copy. This is the one shared adapter: no other crate implements the buffer traits for these two.
//!
//! There is nothing to call. Rust looks at a crate only if the program names it, so take the types from here, or write
//! `use gatotkaca_iouring_streams as _;` once:
//!
//! ```
//! use gatotkaca_iouring_streams::ring_bytes::bytes::BytesMut;
//! use gatotkaca_iouring_contracts::buf::IoBufMut;
//!
//! // To receive behind what a buffer holds already, hand in the rest of its room.
//! let mut buf = BytesMut::from("half a mess");
//! buf.reserve(4096);
//! let rest = buf.into_spare(); // give this to `recv` or `read`
//! let buf = rest.into_inner();
//! # assert_eq!(buf, "half a mess");
//! ```
//!
//! A read or receive starts at the front of a `BytesMut` and leaves it with exactly what came. It never makes room: into a
//! full buffer it returns 0, which looks like the end, so reserve first.

pub use bytes;
use bytes::{Bytes, BytesMut};
use gatotkaca_iouring_contracts::buf::{IoBuf, IoBufMut};

/// Whose implementations these are, for the parameter `By` of the buffer traits. It is only ever named where the compiler
/// has to choose between several.
pub enum ForBytes {}

// SAFETY: the bytes are static, on the heap, or an owner's that `Bytes` keeps on the heap. Nobody can change them while
// this handle exists.
unsafe impl IoBuf<ForBytes> for Bytes {
    fn read_ptr(&self) -> *const u8 {
        self.as_ptr()
    }

    fn bytes_init(&self) -> usize {
        self.len()
    }
}

// SAFETY: the bytes are on the heap, and only this handle reaches them.
unsafe impl IoBuf<ForBytes> for BytesMut {
    fn read_ptr(&self) -> *const u8 {
        self.as_ptr()
    }

    fn bytes_init(&self) -> usize {
        self.len()
    }
}

// SAFETY: the room is `capacity` bytes on the heap that no other handle reaches, also when the allocation is shared with
// parts split off.
unsafe impl IoBufMut<ForBytes> for BytesMut {
    fn write_ptr(&mut self) -> *mut u8 {
        // Not `as_mut_ptr`: that is the pointer of a slice of the initialized bytes, and may not be used past them. The
        // spare room of an empty buffer is all of it.
        let len = self.len();
        // SAFETY: zero bytes are always initialized.
        unsafe { self.set_len(0) };
        let ptr = self.spare_capacity_mut().as_mut_ptr().cast();
        // SAFETY: as before; nothing was written.
        unsafe { self.set_len(len) };
        ptr
    }

    fn bytes_total(&mut self) -> usize {
        self.capacity()
    }

    unsafe fn set_init(&mut self, len: usize) {
        // SAFETY: the caller promises `len` initialized bytes inside the capacity.
        unsafe { self.set_len(len) }
    }
}
