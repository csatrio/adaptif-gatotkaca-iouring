//! The buffers of the standard library.

use std::{rc::Rc, sync::Arc};

use super::{IoBuf, IoBufMut};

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
