//! `io_uring_enter` that fails at times as the kernel may: with a signal, for want of memory or room, or after a part of the entries.
//!
//! `io-uring` calls it through `syscall` of the C library. A function of that name in the test takes its place, for this binary only.
#![allow(dead_code, reason = "each test file uses its own part")]

use std::{
    cell::Cell,
    ffi::{c_int, c_long},
    mem,
    sync::LazyLock,
};

thread_local! {
    /// Of each thread: one call in so many is hit, none if it is 0, and the state of the dice.
    static RATE: Cell<(u64, u64)> = const { Cell::new((0, 1)) };
    /// The next so many calls that submit something fail with this errno.
    static NEXT: Cell<(u32, c_int)> = const { Cell::new((0, 0)) };
    /// How many calls were hit.
    static HITS: Cell<u64> = const { Cell::new(0) };
}

/// From now on one call in `rate` of this thread fails, none if it is 0. The same `seed` gives the same faults.
pub fn plant(rate: u64, seed: u64) {
    RATE.set((rate, seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1));
}

/// The next `count` calls of this thread that submit something fail with `errno`.
pub fn refuse(count: u32, errno: c_int) {
    NEXT.set((count, errno));
}

pub fn hits() -> u64 {
    HITS.get()
}

type Syscall = extern "C" fn(c_long, c_long, c_long, c_long, c_long, c_long, c_long) -> c_long;

static REAL: LazyLock<Syscall> = LazyLock::new(|| {
    // SAFETY: a name with an end. It is the next `syscall` after the one below.
    let real = unsafe { libc::dlsym(libc::RTLD_NEXT, c"syscall".as_ptr()) };
    assert!(!real.is_null());
    // SAFETY: the C library's function takes up to six numbers after the first, and reads no more than the call needs.
    unsafe { mem::transmute::<*mut libc::c_void, Syscall>(real) }
});

fn roll(sides: u64) -> u64 {
    let (rate, mut x) = RATE.get();
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    RATE.set((rate, x));
    (x >> 11) % sides
}

fn fail(errno: c_int) -> c_long {
    HITS.set(HITS.get() + 1);
    // SAFETY: the errno of this thread.
    unsafe { *libc::__errno_location() = errno };
    -1
}

/// In place of that of the C library.
// SAFETY: it does what that does, or fails as the kernel can.
#[unsafe(no_mangle)]
extern "C" fn syscall(number: c_long, fd: c_long, submit: c_long, wait: c_long, flags: c_long, arg: c_long, size: c_long) -> c_long {
    if number == libc::SYS_io_uring_enter && submit > 0 && NEXT.get().0 > 0 {
        let (count, errno) = NEXT.get();
        NEXT.set((count - 1, errno));
        return fail(errno);
    }
    let planted = number == libc::SYS_io_uring_enter && RATE.get().0 > 0 && roll(RATE.get().0) == 0;
    if planted {
        match roll(4) {
            // Only what submits can want memory or room.
            0 if submit > 0 => return fail(libc::EAGAIN),
            1 if submit > 0 => return fail(libc::EBUSY),
            // It took a part, and does not wait then.
            2 if submit > 1 => {
                HITS.set(HITS.get() + 1);
                return REAL(number, fd, 1 + roll(submit as u64 - 1) as c_long, 0, flags, arg, size);
            }
            // Only what waits can be interrupted, and before it waits the kernel does the work that was there, such as of a timer that went off.
            _ if wait > 0 => {
                REAL(number, fd, 0, 0, flags, arg, size);
                return fail(libc::EINTR);
            }
            _ => {}
        }
    }
    REAL(number, fd, submit, wait, flags, arg, size)
}
