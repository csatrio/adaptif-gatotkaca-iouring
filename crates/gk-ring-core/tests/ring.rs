//! The ring core on a real ring: rows P1 to P33 of docs/PARITY.md.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

mod common;

use std::{
    cell::RefCell,
    io::{ErrorKind, Read as _, Write as _},
    os::fd::{AsRawFd, OwnedFd},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

use common::*;
use gk_ring_core::ring::{Handle, Op, Ring, SharedFd};

fn errno<T>(result: std::io::Result<T>) -> Option<i32> {
    result.err().and_then(|error| error.raw_os_error())
}

#[test]
fn p1_an_operation_reaches_the_kernel_when_the_ring_is_driven() {
    let ring = Ring::new(8).unwrap();
    let (mut reader, writer) = pipe();
    // SAFETY: a plain call on an open file.
    unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) };
    let mut op = ring.start(Write(SharedFd::new(OwnedFd::from(writer)), b"hi".to_vec()));
    let mut got = [0; 2];
    assert_eq!(reader.read(&mut got).unwrap_err().kind(), ErrorKind::WouldBlock);
    ring.submit().unwrap();
    assert_eq!(reader.read(&mut got).unwrap(), 2);
    let Poll::Ready((Ok(2), buf)) = poll_once(&mut op) else { panic!("not done") };
    assert_eq!(buf, b"hi");
}

#[test]
fn p2_p3_more_operations_than_the_queues_hold_all_complete() {
    let ring = Ring::builder().entries(4).completions(8).build().unwrap();
    let ops: Vec<_> = (0..500).map(|_| ring.start(Nop)).collect();
    block_on(&ring, async {
        for op in ops {
            assert_eq!(op.await.unwrap(), 0);
        }
    });
}

#[test]
fn p2_an_operation_that_cannot_start_hands_its_buffer_back() {
    let ring = Ring::new(4).unwrap();
    let handle: Handle = (*ring).clone();
    let (reader, _writer) = pipe();
    drop(ring);
    let mut op = handle.start(Read(SharedFd::new(OwnedFd::from(reader)), vec![7u8; 3]));
    let Poll::Ready((Err(error), buf)) = poll_once(&mut op) else { panic!("not rejected") };
    assert_eq!((error.to_string().as_str(), buf), ("the io_uring ring was dropped", vec![7u8; 3]));
}

#[test]
fn p4_submit_does_not_wait() {
    let ring = Ring::new(4).unwrap();
    let mut hour = ring.start(Hour::new());
    let start = Instant::now();
    ring.submit().unwrap();
    ring.submit().unwrap();
    assert!(start.elapsed() < Duration::from_secs(1));
    assert!(poll_once(&mut hour).is_pending());
}

#[test]
fn p6_a_time_out_is_a_normal_return() {
    let ring = Ring::new(4).unwrap();
    let start = Instant::now();
    ring.park_timeout(Duration::from_millis(30)).unwrap();
    assert!((30..5000).contains(&start.elapsed().as_millis()));
}

#[test]
fn p7_a_signal_is_a_normal_return() {
    extern "C" fn nothing(_: libc::c_int) {}
    // SAFETY: a zeroed `sigaction` with a handler that does nothing; without `SA_RESTART`.
    unsafe {
        let mut action: libc::sigaction = std::mem::zeroed();
        action.sa_sigaction = nothing as extern "C" fn(libc::c_int) as usize;
        assert_eq!(libc::sigaction(libc::SIGUSR1, &action, std::ptr::null_mut()), 0);
    }
    let ring = Ring::new(4).unwrap();
    // SAFETY: no arguments.
    let this = unsafe { libc::pthread_self() };
    let start = Instant::now();
    std::thread::scope(|scope| {
        scope.spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            // SAFETY: the thread is alive: it waits for this scope.
            unsafe { libc::pthread_kill(this, libc::SIGUSR1) };
        });
        ring.park_timeout(Duration::from_secs(20)).unwrap();
    });
    assert!(start.elapsed() < Duration::from_secs(10));
}

#[test]
fn p9_a_failure_is_the_errno() {
    let ring = Ring::new(4).unwrap();
    let (_reader, writer) = pipe();
    let (result, buf) = block_on(&ring, ring.start(Read(SharedFd::new(OwnedFd::from(writer)), Vec::with_capacity(4))));
    assert_eq!((errno(result), buf.len()), (Some(libc::EBADF), 0));
}

#[test]
fn p10_p30_a_dropped_operation_keeps_its_buffer_and_file_until_it_is_cancelled() {
    let ring = Ring::new(4).unwrap();
    let (reader, mut writer) = pipe();
    let (buf, freed) = Tracked::new(16);
    let op = ring.start(Read(SharedFd::new(OwnedFd::from(reader)), buf));
    ring.submit().unwrap();
    drop(op);
    assert!(!freed.get());
    writer.write_all(b"x").expect("the reading end is still open");
    while !freed.get() {
        ring.park_timeout(Duration::from_secs(5)).unwrap();
    }
    assert_eq!(writer.write(b"x").unwrap_err().kind(), ErrorKind::BrokenPipe);
}

#[test]
fn p10_dropping_before_the_submit_is_safe_too() {
    let ring = Ring::new(4).unwrap();
    let (reader, _writer) = pipe();
    let (buf, freed) = Tracked::new(16);
    drop(ring.start(Read(SharedFd::new(OwnedFd::from(reader)), buf)));
    assert!(!freed.get());
    while !freed.get() {
        ring.park_timeout(Duration::from_secs(5)).unwrap();
    }
}

#[test]
fn p11_a_dropped_close_still_closes() {
    let ring = Ring::new(4).unwrap();
    let (mut reader, writer) = pipe();
    drop(SharedFd::new(OwnedFd::from(writer)).close(&ring).unwrap());
    ring.submit().unwrap();
    assert_eq!(reader.read(&mut [0]).unwrap(), 0, "the end of the pipe");
}

thread_local! {
    /// For wakers, which cannot hold a handle: it is not `Send`.
    static HANDLE: RefCell<Option<Handle>> = const { RefCell::new(None) };
    static STARTED: RefCell<Vec<Op<Nop>>> = const { RefCell::new(Vec::new()) };
}

struct StartsOnWake;

impl Wake for StartsOnWake {
    fn wake(self: Arc<Self>) {
        let handle = HANDLE.with_borrow(|handle| handle.clone().unwrap());
        STARTED.with_borrow_mut(|started| started.push(handle.start(Nop)));
        drop(handle.start(Hour::new()));
    }
}

#[test]
fn p13_a_waker_may_use_the_ring() {
    let ring = Ring::new(4).unwrap();
    HANDLE.set(Some((*ring).clone()));
    let waker = Waker::from(Arc::new(StartsOnWake));
    let mut op = ring.start(Nop);
    assert!(std::pin::Pin::new(&mut op).poll(&mut Context::from_waker(&waker)).is_pending());
    ring.submit().unwrap();
    let started = STARTED.take().pop().expect("the waker ran");
    assert_eq!(block_on(&ring, started).unwrap(), 0);
    HANDLE.set(None);
}

struct Panics;

impl Wake for Panics {
    fn wake(self: Arc<Self>) {
        panic!("a waker that panics");
    }
}

#[test]
fn p5_p15_a_panic_in_a_waker_loses_no_other_wake() {
    let ring = Ring::new(4).unwrap();
    let flag = Arc::new(Flag(AtomicBool::new(false)));
    let (mut a, mut b) = (ring.start(Nop), ring.start(Nop));
    let (panics, good) = (Waker::from(Arc::new(Panics)), Waker::from(flag.clone()));
    assert!(std::pin::Pin::new(&mut a).poll(&mut Context::from_waker(&panics)).is_pending());
    assert!(std::pin::Pin::new(&mut b).poll(&mut Context::from_waker(&good)).is_pending());
    assert!(catch_unwind(AssertUnwindSafe(|| ring.submit())).is_err());
    assert!(!flag.0.load(SeqCst));
    // Nothing is in flight: if this slept, it would never return.
    ring.park().unwrap();
    assert!(flag.0.load(SeqCst));
}

#[test]
fn p16_p17_dropping_the_ring_ends_what_waits() {
    let ring = Ring::new(4).unwrap();
    let (reader, _writer) = pipe();
    let (buf, freed) = Tracked::new(16);
    let mut read = ring.start(Read(SharedFd::new(OwnedFd::from(reader)), buf));
    let flag = Arc::new(Flag(AtomicBool::new(false)));
    let waker = Waker::from(flag.clone());
    assert!(std::pin::Pin::new(&mut read).poll(&mut Context::from_waker(&waker)).is_pending());
    let (dropped, dropped_freed) = Tracked::new(16);
    let (other, _other_writer) = pipe();
    drop(ring.start(Read(SharedFd::new(OwnedFd::from(other)), dropped)));
    let start = Instant::now();
    drop(ring);
    assert!(start.elapsed() < Duration::from_secs(1));
    assert!(flag.0.load(SeqCst) && dropped_freed.get() && !freed.get());
    let Poll::Ready((result, _buf)) = poll_once(&mut read) else { panic!("not ended") };
    assert_eq!(errno(result), Some(libc::ECANCELED));
}

#[test]
fn p16_a_panic_while_the_ring_is_dropped_still_closes_it() {
    let ring = Ring::new(4).unwrap();
    let handle = (*ring).clone();
    let mut hour = ring.start(Hour::new());
    let waker = Waker::from(Arc::new(Panics));
    assert!(std::pin::Pin::new(&mut hour).poll(&mut Context::from_waker(&waker)).is_pending());
    assert!(catch_unwind(AssertUnwindSafe(|| drop(ring))).is_err());
    assert_eq!(handle.as_raw_fd(), -1);
    assert_eq!(
        errno(match poll_once(&mut hour) {
            Poll::Ready(result) => result,
            Poll::Pending => panic!("not ended"),
        }),
        Some(libc::ECANCELED)
    );
}

#[test]
fn p31_p32_p33_closing() {
    let ring = Ring::new(4).unwrap();
    let (mut reader, writer) = pipe();
    let fd = SharedFd::new(OwnedFd::from(writer));
    let other = fd.clone();
    let fd = fd.close(&ring).expect_err("another handle exists");
    drop(other);
    block_on(&ring, fd.close(&ring).unwrap()).unwrap();
    assert_eq!(reader.read(&mut [0]).unwrap(), 0);

    let (mut reader, writer) = pipe();
    drop(SharedFd::new(OwnedFd::from(writer)));
    assert_eq!(reader.read(&mut [0]).unwrap(), 0, "closed without the ring");
}

#[test]
fn a_close_on_a_dropped_ring_closes_the_file() {
    let ring = Ring::new(4).unwrap();
    let handle = (*ring).clone();
    drop(ring);
    let (mut reader, writer) = pipe();
    let mut close = SharedFd::new(OwnedFd::from(writer)).close(&handle).unwrap();
    assert!(matches!(poll_once(&mut close), Poll::Ready(Ok(()))));
    assert_eq!(reader.read(&mut [0]).unwrap(), 0);
}

#[test]
fn p8_operations_wait_side_by_side() {
    let ring = Ring::new(4).unwrap();
    let (reader, writer) = pipe();
    let read = ring.start(Read(SharedFd::new(OwnedFd::from(reader)), Vec::with_capacity(8)));
    let write = ring.start(Write(SharedFd::new(OwnedFd::from(writer)), "ping"));
    let ((read, buf), (written, _)) = block_on(&ring, async { (read.await, write.await) });
    assert_eq!((read.unwrap(), written.unwrap(), buf.as_slice()), (4, 4, &b"ping"[..]));
}

/// `<T as IsSend<_>>::NAMED` does not compile if `T` is `Send`: two implementations fit then.
trait IsSend<A> {
    const NAMED: () = ();
}
impl<T> IsSend<()> for T {}
impl<T: Send> IsSend<u8> for T {}

/// Rule R9 of docs/PORTING.md. The pointer to the shared state would allow it: it is the state that forbids it.
const _: () = {
    let () = <Handle as IsSend<_>>::NAMED;
    let () = <Ring as IsSend<_>>::NAMED;
    let () = <Op<Write<&'static str>> as IsSend<_>>::NAMED;
};

#[test]
fn one_file_is_used_from_the_rings_of_two_threads() {
    let (reader, writer) = pipe();
    let writer = SharedFd::new(OwnedFd::from(writer));
    let threads = [writer.clone(), writer].map(|writer| {
        std::thread::spawn(move || {
            let ring = Ring::new(4).unwrap();
            block_on(&ring, ring.start(Write(writer, "ping"))).0.unwrap()
        })
    });
    assert_eq!(threads.map(|thread| thread.join().unwrap()), [4, 4]);
    let mut text = String::new();
    // Ends only if the last handle closed the file.
    (&reader).read_to_string(&mut text).unwrap();
    assert_eq!(text, "pingping");
}
