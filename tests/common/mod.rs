//! The smallest executor that can drive a ring, and operations for the tests.
#![allow(dead_code, reason = "each test file uses its own part")]

use std::{
    cell::Cell,
    io::{self, PipeReader, PipeWriter},
    pin::pin,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    task::{Context, Poll, Wake, Waker},
};

use adaptif_gatotkaca_iouring::{
    buf::{IoBuf, IoBufMut},
    io_uring::{opcode, squeue::Entry, types::Timespec},
    ring::{AsTarget, Extension, Operation, Ring, SharedFd},
    with_target,
};

#[derive(Default)]
pub struct Flag(pub AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, SeqCst);
    }
}

/// Run `future` on `ring`: poll it when woken, else park.
pub fn block_on<X: Extension, F: Future>(ring: &Ring<X>, future: F) -> F::Output {
    let flag = Arc::new(Flag(AtomicBool::new(true)));
    let waker = Waker::from(flag.clone());
    let mut future = pin!(future);
    loop {
        if flag.0.swap(false, SeqCst) {
            if let Poll::Ready(output) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
                return output;
            }
        } else {
            ring.park().unwrap();
        }
    }
}

/// Poll once, with a waker that does nothing.
pub fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    std::pin::Pin::new(future).poll(&mut Context::from_waker(Waker::noop()))
}

pub fn pipe() -> (PipeReader, PipeWriter) {
    io::pipe().unwrap()
}

pub struct Nop;

// SAFETY: no pointers and no file.
unsafe impl Operation for Nop {
    type Output = io::Result<u32>;

    fn entry(&mut self) -> Entry {
        opcode::Nop::new().build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<u32> {
        result
    }
}

/// Runs for an hour unless it is cancelled.
pub struct Hour(Box<Timespec>);

impl Hour {
    pub fn new() -> Self {
        Self(Box::new(Timespec::new().sec(3600)))
    }
}

// SAFETY: the time is on the heap and lives as long as the value.
unsafe impl Operation for Hour {
    type Output = io::Result<u32>;

    fn entry(&mut self) -> Entry {
        opcode::Timeout::new(&*self.0).build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<u32> {
        result
    }
}

pub struct Read<F, B>(pub F, pub B);

// SAFETY: the buffer's memory does not move or go away while the value lives, and the value holds the file.
unsafe impl<F: AsTarget, B: IoBufMut> Operation for Read<F, B> {
    type Output = (io::Result<u32>, B);

    fn entry(&mut self) -> Entry {
        let (ptr, len) = (self.1.write_ptr(), self.1.bytes_total() as u32);
        with_target!(self.0.target(), |fd| opcode::Read::new(fd, ptr, len).offset(u64::MAX).build())
    }

    fn complete(mut self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        if let Ok(n) = &result {
            // SAFETY: the kernel wrote `n` bytes.
            unsafe { self.1.set_init(*n as usize) };
        }
        (result, self.1)
    }
}

pub struct Write<B>(pub SharedFd, pub B);

// SAFETY: as for `Read`.
unsafe impl<B: IoBuf> Operation for Write<B> {
    type Output = (io::Result<u32>, B);

    fn entry(&mut self) -> Entry {
        let (ptr, len) = (self.1.read_ptr(), self.1.bytes_init() as u32);
        with_target!(self.0.target(), |fd| opcode::Write::new(fd, ptr, len).offset(u64::MAX).build())
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        (result, self.1)
    }
}

/// A buffer that tells when it is freed.
pub struct Tracked(pub Vec<u8>, pub Rc<Cell<bool>>);

impl Tracked {
    pub fn new(len: usize) -> (Self, Rc<Cell<bool>>) {
        let freed = Rc::new(Cell::new(false));
        (Self(Vec::with_capacity(len), freed.clone()), freed)
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        self.1.set(true);
    }
}

// SAFETY: that of the `Vec`.
unsafe impl IoBufMut for Tracked {
    fn write_ptr(&mut self) -> *mut u8 {
        self.0.write_ptr()
    }

    fn bytes_total(&mut self) -> usize {
        self.0.bytes_total()
    }

    unsafe fn set_init(&mut self, len: usize) {
        // SAFETY: the caller's promise.
        unsafe { self.0.set_init(len) }
    }
}
