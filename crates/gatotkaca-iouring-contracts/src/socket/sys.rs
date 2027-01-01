//! The call, and the levels of the options. This crate has no `libc`, so both are declared here.

use std::{
    ffi::{c_int, c_void},
    io,
    os::fd::RawFd,
};

// They have other numbers for most options. `io-uring` is not made for them either.
#[cfg(any(target_arch = "mips", target_arch = "mips32r6", target_arch = "mips64", target_arch = "mips64r6"))]
compile_error!("the socket options of MIPS have other numbers, which are not known here");
#[cfg(any(target_arch = "sparc", target_arch = "sparc64"))]
compile_error!("the socket options of SPARC have other numbers, which are not known here");

pub(super) const SOL_SOCKET: c_int = 1;
pub(super) const IPPROTO_IP: c_int = 0;
pub(super) const IPPROTO_TCP: c_int = 6;
pub(super) const IPPROTO_UDP: c_int = 17;
pub(super) const IPPROTO_IPV6: c_int = 41;

unsafe extern "C" {
    /// `socklen_t` is a `u32` on Linux.
    fn setsockopt(socket: c_int, level: c_int, name: c_int, value: *const c_void, len: u32) -> c_int;
}

/// Set the option `number` to `value`, which holds no pointer.
pub(super) fn set(fd: RawFd, level: c_int, number: c_int, value: &[u8]) -> io::Result<()> {
    // The longest value has 20 bytes: nothing is cut.
    let len = value.len() as u32;
    // SAFETY: the kernel reads `len` bytes, which are there, and keeps none of them.
    if unsafe { setsockopt(fd, level, number, value.as_ptr().cast(), len) } == 0 { Ok(()) } else { Err(io::Error::last_os_error()) }
}
