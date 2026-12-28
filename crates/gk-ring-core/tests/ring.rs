//! The ring core on a real ring: operations, rows P1 to P3, P8 to P11 and P30 to P33 of docs/PARITY.md.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

mod common;

use std::{
    io::{ErrorKind, Read as _, Write as _},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    task::Poll,
    time::Duration,
};

use common::*;
use gk_ring_core::ring::{Close, GkRingBuilder, Handle, Op, SharedFd};
use gk_ring_scheduler::Scheduler;

/// The close of a file that has no other handle.
#[track_caller]
fn only(close: Result<Op<Close>, SharedFd>) -> Test<Op<Close>> {
    match close {
        Ok(close) => Ok(close),
        Err(_) => Err(Failure::missing("the only handle")),
    }
}

#[test]
fn p1_an_operation_reaches_the_kernel_when_the_ring_is_driven() -> Test {
    on_ring(|ring| {
        let (mut reader, writer) = pipe()?;
        // SAFETY: a plain call on an open file.
        unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) };
        let mut op = ring.start(Write(SharedFd::new(OwnedFd::from(writer)), b"hi".to_vec()));
        let mut got = [0; 2];
        assert_eq!(kind(reader.read(&mut got)), Some(ErrorKind::WouldBlock));
        ring.submit()?;
        assert_eq!(reader.read(&mut got)?, 2);
        let Poll::Ready((Ok(2), buf)) = poll_once(&mut op) else { panic!("not done") };
        assert_eq!(buf, b"hi");
        Ok(())
    })
}

#[test]
fn p2_p3_more_operations_than_the_queues_hold_all_complete() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(4).completions(8), ())?;
    let ops: Vec<_> = (0..500).map(|_| ring.start(Nop)).collect();
    block_on(&ring, async {
        for op in ops {
            assert_eq!(op.await?, 0);
        }
        Test::Ok(())
    })?;
    Ok(())
}

#[test]
fn p2_an_operation_that_cannot_start_hands_its_buffer_back() -> Test {
    let ring = Scheduler::new(4)?;
    let handle: Handle = (*ring).clone();
    let (reader, _writer) = pipe()?;
    drop(ring);
    let mut op = handle.start(Read(SharedFd::new(OwnedFd::from(reader)), vec![7u8; 3]));
    let Poll::Ready((Err(error), buf)) = poll_once(&mut op) else { panic!("not rejected") };
    assert_eq!((error.kind(), error.raw_os_error(), buf), (ErrorKind::NotConnected, None, vec![7u8; 3]));
    Ok(())
}

#[test]
fn an_operation_polled_after_it_ended_stays_pending() -> Test {
    let ring = Scheduler::new(4)?;
    let mut done = ring.start(Nop);
    ring.submit()?;
    assert!(matches!(poll_once(&mut done), Poll::Ready(Ok(0))));
    // It takes the slot of the one that ended, which must not hear of it.
    let mut next = ring.start(Nop);
    ring.submit()?;
    assert!(poll_once(&mut done).is_pending());
    assert!(matches!(poll_once(&mut next), Poll::Ready(Ok(0))));

    let handle = (*ring).clone();
    drop(ring);
    let mut refused = handle.start(Nop);
    assert!(matches!(poll_once(&mut refused), Poll::Ready(Err(_))));
    assert!(poll_once(&mut refused).is_pending());
    Ok(())
}

#[test]
fn p9_a_failure_is_the_errno() -> Test {
    on_ring(|ring| {
        let (_reader, writer) = pipe()?;
        let (result, buf) = block_on(ring, ring.start(Read(SharedFd::new(OwnedFd::from(writer)), Vec::with_capacity(4))));
        assert_eq!((errno(result), buf.len()), (Some(libc::EBADF), 0));
        Ok(())
    })
}

#[test]
fn p10_p30_a_dropped_operation_keeps_its_buffer_and_file_until_it_is_cancelled() -> Test {
    on_ring(|ring| {
        let (reader, mut writer) = pipe()?;
        let (buf, freed) = Tracked::new(16);
        let op = ring.start(Read(SharedFd::new(OwnedFd::from(reader)), buf));
        ring.submit()?;
        drop(op);
        assert!(!freed.get());
        writer.write_all(b"x")?; // the reading end is still open
        while !freed.get() {
            ring.park_timeout(Duration::from_secs(5))?;
        }
        assert_eq!(kind(writer.write(b"x")), Some(ErrorKind::BrokenPipe));
        Ok(())
    })
}

#[test]
fn p10_dropping_before_the_submit_is_safe_too() -> Test {
    on_ring(|ring| {
        let (reader, _writer) = pipe()?;
        let (buf, freed) = Tracked::new(16);
        drop(ring.start(Read(SharedFd::new(OwnedFd::from(reader)), buf)));
        assert!(!freed.get());
        while !freed.get() {
            ring.park_timeout(Duration::from_secs(5))?;
        }
        Ok(())
    })
}

#[test]
fn p11_a_dropped_close_still_closes() -> Test {
    on_ring(|ring| {
        let (mut reader, writer) = pipe()?;
        drop(only(SharedFd::new(OwnedFd::from(writer)).close(ring))?);
        ring.submit()?;
        assert_eq!(reader.read(&mut [0])?, 0, "the end of the pipe");
        Ok(())
    })
}

#[test]
fn p31_p32_p33_closing() -> Test {
    on_ring(|ring| {
        let (mut reader, writer) = pipe()?;
        let fd = SharedFd::new(OwnedFd::from(writer));
        let other = fd.clone();
        let Err(fd) = fd.close(ring) else { panic!("another handle exists") };
        drop(other);
        block_on(ring, only(fd.close(ring))?)?;
        assert_eq!(reader.read(&mut [0])?, 0);

        let (mut reader, writer) = pipe()?;
        drop(SharedFd::new(OwnedFd::from(writer)));
        assert_eq!(reader.read(&mut [0])?, 0, "closed without the ring");
        Ok(())
    })
}

#[test]
fn a_close_on_a_dropped_ring_closes_the_file() -> Test {
    let ring = Scheduler::new(4)?;
    let handle = (*ring).clone();
    drop(ring);
    let (mut reader, writer) = pipe()?;
    let mut close = only(SharedFd::new(OwnedFd::from(writer)).close(&handle))?;
    assert!(matches!(poll_once(&mut close), Poll::Ready(Ok(()))));
    assert_eq!(reader.read(&mut [0])?, 0);
    Ok(())
}

#[test]
fn p8_operations_wait_side_by_side() -> Test {
    on_ring(|ring| {
        let (reader, writer) = pipe()?;
        let read = ring.start(Read(SharedFd::new(OwnedFd::from(reader)), Vec::with_capacity(8)));
        let write = ring.start(Write(SharedFd::new(OwnedFd::from(writer)), "ping"));
        let ((read, buf), (written, _)) = block_on(ring, async { (read.await, write.await) });
        assert_eq!((read?, written?, buf.as_slice()), (4, 4, &b"ping"[..]));
        Ok(())
    })
}

#[test]
fn p32_a_close_that_the_ring_cannot_take_still_tells_of_an_error() -> Test {
    let ring = Scheduler::new(4)?;
    let handle = (*ring).clone();
    drop(ring);
    let (reader, _writer) = pipe()?;
    // A high number, which no other test gets meanwhile.
    // SAFETY: a plain call on an open file.
    let fd = unsafe { libc::fcntl(reader.as_raw_fd(), libc::F_DUPFD_CLOEXEC, 900) };
    assert!(fd >= 900);
    // SAFETY: a new descriptor that nobody else has. It is closed behind its owner's back, for a close that fails.
    let owned = unsafe { SharedFd::new(OwnedFd::from_raw_fd(fd)) };
    let mut close = only(owned.close(&handle))?;
    // SAFETY: as above; the owner only tries to close it again.
    assert_eq!(unsafe { libc::close(fd) }, 0);
    let Poll::Ready(result) = poll_once(&mut close) else { panic!("not ended") };
    assert_eq!(errno(result), Some(libc::EBADF));
    Ok(())
}
