//! Operations for the tests, and what they bring.

use std::{
    cell::{Cell, RefCell},
    io,
    pin::Pin,
    rc::Rc,
    sync::atomic::Ordering::SeqCst,
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use gatotkaca_iouring_contracts::{
    buf::{IoBuf, IoBufMut},
    completion::{Completion, Completions},
    target::AsTarget,
};
use gatotkaca_iouring_core::{
    ring::{Op, Operation, SharedFd, WhileAside},
    with_target,
};
use gatotkaca_iouring_scheduler::{Extension, Scheduler};
use io_uring::{
    opcode,
    squeue::Entry,
    types::{Fd, Timespec},
};

use super::executor::Flag;

/// When an operation hears that its ring closed while the kernel had it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lost {
    /// A task waits for it.
    Awaited,
    /// It was set aside before the ring closed.
    Aside,
    /// It is set aside after the ring closed.
    AsideLater,
}

/// Poll `operation` once, close its ring without a wait for the kernel, and tell whether the task was woken and what a poll says then. The
/// future comes back: it is for the caller to drop it, or not.
pub fn after_the_end<O: Operation>(ring: Scheduler, mut operation: Op<O>, how: Lost) -> (bool, Poll<O::Output>, Op<O>) {
    assert_eq!(ring.settings().shutdown_wait, Duration::ZERO, "the kernel would be waited for");
    let flag = std::sync::Arc::new(Flag::default());
    let waker = Waker::from(flag.clone());
    assert!(Pin::new(&mut operation).poll(&mut Context::from_waker(&waker)).is_pending());
    if how == Lost::Aside {
        operation.set_aside(WhileAside::GoesOn);
    }
    flag.0.store(false, SeqCst);
    drop(ring);
    let woken = flag.0.load(SeqCst);
    if how == Lost::AsideLater {
        operation.set_aside(WhileAside::GoesOn);
    }
    let polled = Pin::new(&mut operation).poll(&mut Context::from_waker(&waker));
    (woken, polled, operation)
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

/// An owner that writes down what it hears, and keeps `T` alive for the kernel.
pub struct Log<T = ()> {
    pub seen: RefCell<Vec<Completion>>,
    _data: T,
}

impl<T: 'static> Log<T> {
    pub fn new(data: T) -> Rc<Self> {
        Rc::new(Self { seen: RefCell::default(), _data: data })
    }

    /// `(entry, res, last)` of each completion.
    pub fn seen(&self) -> Vec<(u8, i32, bool)> {
        self.seen.borrow().iter().map(|c| (c.entry, c.res, c.last)).collect()
    }

    /// Drive `ring` until `count` completions came.
    pub fn wait<X: Extension>(&self, ring: &Scheduler<X>, count: usize) -> io::Result<()> {
        let start = Instant::now();
        while self.seen.borrow().len() < count {
            assert!(start.elapsed() < Duration::from_secs(10), "only {:?} came", self.seen());
            ring.park_timeout(Duration::from_secs(1))?;
        }
        Ok(())
    }
}

impl<T: 'static> Completions for Log<T> {
    fn completed(&self, completion: Completion) {
        self.seen.borrow_mut().push(completion);
    }
}

/// A message to another ring.
pub struct Message {
    pub ring: i32,
    pub user_data: u64,
}

// SAFETY: no pointers; the test keeps the other ring open.
unsafe impl Operation for Message {
    type Output = io::Result<u32>;

    fn entry(&mut self) -> Entry {
        opcode::MsgRingData::new(Fd(self.ring), 42, self.user_data, None).build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<u32> {
        result
    }
}
