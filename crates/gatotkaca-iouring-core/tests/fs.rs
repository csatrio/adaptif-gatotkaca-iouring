//! Files on a real ring: rows P12 and P40 to P47 of docs/PARITY.md.
#![cfg(all(feature = "fs", not(miri)))] // io_uring is a system call miri does not know.

mod common;
#[path = "common/faults.rs"]
mod faults;

use std::{
    fs::File,
    io::{self, ErrorKind, Read as _},
    os::fd::{AsRawFd, OwnedFd},
    path::{Path, PathBuf},
    task::Poll,
    time::Duration,
};

use common::*;
use gatotkaca_iouring_contracts::buf::IoBufMut;
use gatotkaca_iouring_core::{
    fs::{self, OpenOptions},
    ring::{Op, Operation, SharedFd},
};
use gatotkaca_iouring_scheduler::Scheduler;

/// A path of its own for each test, removed at the end.
struct Temp(PathBuf);

impl Temp {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("adaptif-gatotkaca-iouring-{}-{name}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        Self(path)
    }

    fn with(name: &str, content: &[u8]) -> io::Result<Self> {
        let temp = Self::new(name);
        std::fs::write(&temp.0, content)?;
        Ok(temp)
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn read_write() -> OpenOptions {
    OpenOptions::new().read(true).write(true)
}

#[test]
fn p40_p43_reads_and_writes_at_an_offset() -> Test {
    on_ring(|ring| {
        let temp = Temp::with("offset", b"hello world")?;
        block_on(ring, async {
            let file = fs::open(ring, &temp.0, &read_write()).await?;
            let (n, data) = fs::write_at(ring, &file, "W", 6).await;
            assert_eq!((n?, data), (1, "W"));
            let mut buf = Vec::with_capacity(64);
            buf.extend_from_slice(b"some old bytes that are longer");
            let (n, buf) = fs::read_at(ring, &file, buf, 4).await;
            assert_eq!((n?, buf.as_slice()), (7, &b"o World"[..]));
            let (n, buf) = fs::read_at(ring, &file, buf.into_slice_mut(2..4)?, 0).await;
            assert_eq!((n?, buf.into_inner().as_slice()), (2, &b"o he"[..]));
            let (n, buf) = fs::read_at(ring, &file, vec![1u8; 4], 100).await;
            assert_eq!((n?, buf.len()), (0, 0), "past the end");
            for offset in [i64::MAX as u64 + 1, u64::MAX] {
                let (error, buf) = fs::read_at(ring, &file, vec![1u8; 4], offset).await;
                assert_eq!((kind(error), buf), (Some(ErrorKind::InvalidInput), vec![1u8; 4]));
                assert_eq!(kind(fs::write_at(ring, &file, "x", offset).await.0), Some(ErrorKind::InvalidInput));
            }
            Test::Ok(())
        })?;
        Ok(())
    })
}

#[test]
fn p41_reads_and_writes_at_the_file_position() -> Test {
    on_ring(|ring| {
        let temp = Temp::with("position", b"abcdef")?;
        block_on(ring, async {
            let file = fs::open(ring, &temp.0, &read_write()).await?;
            assert_eq!(fs::read(ring, &file, vec![0u8; 2]).await.1, b"ab");
            assert_eq!(fs::write(ring, &file, "XY").await.0?, 2);
            assert_eq!(fs::read(ring, &file, vec![0u8; 9]).await.1, b"ef");
            Test::Ok(())
        })?;
        assert_eq!(std::fs::read(&temp.0)?, b"abXYef");
        Ok(())
    })
}

#[test]
fn several_buffers_at_the_file_position() -> Test {
    on_ring(|ring| {
        let temp = Temp::with("vectored", b"abcdefgh")?;
        block_on(ring, async {
            let file = fs::open(ring, &temp.0, &read_write()).await?;
            let bufs = vec![vec![1u8; 2], Vec::new(), vec![1u8; 3]];
            let (n, bufs) = fs::read_vectored(ring, &file, bufs).await;
            assert_eq!((n?, bufs), (5, vec![b"ab".to_vec(), Vec::new(), b"cde".to_vec()]));
            assert_eq!(fs::write_vectored(ring, &file, vec!["X", "", "YZ12"]).await.0?, 5);
            let (n, bufs) = fs::read_vectored(ring, &file, vec![vec![1u8; 2]; 2]).await;
            assert_eq!((n?, bufs), (0, vec![Vec::new(); 2]), "the end");
            // More than the kernel takes: the rest is left out.
            assert_eq!(fs::write_vectored(ring, &file, vec!["."; 1025]).await.0?, 1024);
            Test::Ok(())
        })?;
        assert_eq!(std::fs::read(&temp.0)?, [&b"abcdeXYZ12"[..], &[b'.'; 1024]].concat());
        Ok(())
    })
}

#[test]
fn a_file_gets_another_length() -> Test {
    on_ring(|ring| {
        let temp = Temp::with("length", b"abcdef")?;
        block_on(ring, async {
            let file = fs::open(ring, &temp.0, &read_write()).await?;
            fs::ftruncate(ring, &file, 3).await?;
            fs::ftruncate(ring, &file, 5).await?;
            assert_eq!(std::fs::read(&temp.0)?, b"abc\0\0");
            assert_eq!(kind(fs::ftruncate(ring, &file, i64::MAX as u64 + 1).await), Some(ErrorKind::InvalidInput));
            let only_read = fs::open(ring, &temp.0, &OpenOptions::new().read(true)).await?;
            assert_eq!(errno(fs::ftruncate(ring, &only_read, 0).await), Some(libc::EINVAL));
            Test::Ok(())
        })
    })
}

#[test]
fn p42_a_buffer_of_4_gib_is_read_into() -> Test {
    on_ring(|ring| {
        let temp = Temp::with("large", b"content")?;
        let file = SharedFd::new(File::open(&temp.0)?);
        // Only address space: the pages are never touched.
        let (n, buf) = block_on(ring, fs::read_at(ring, &file, Vec::with_capacity(1 << 32), 0));
        assert_eq!((n?, buf.as_slice()), (7, &b"content"[..]));
        Ok(())
    })
}

#[test]
fn p44_p45_opening() -> Test {
    on_ring(|ring| {
        let temp = Temp::new("open");
        let new = OpenOptions::new;
        let refused = |path: &Path, options: OpenOptions| kind(block_on(ring, fs::open(ring, path, &options)));
        assert_eq!(refused(&temp.0, new().read(true)), Some(ErrorKind::NotFound));
        let file = block_on(ring, fs::open(ring, &temp.0, &new().write(true).create_new(true).mode(0o600)))?;
        // SAFETY: a plain call on an open file.
        assert_eq!(unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFD) }, libc::FD_CLOEXEC);
        assert_eq!(std::os::unix::fs::PermissionsExt::mode(&std::fs::metadata(&temp.0)?.permissions()) & 0o777, 0o600);
        assert_eq!(refused(&temp.0, new().write(true).create_new(true)), Some(ErrorKind::AlreadyExists));
        std::fs::write(&temp.0, "12345")?;
        block_on(ring, async {
            let file = fs::open(ring, &temp.0, &new().append(true)).await?;
            fs::write(ring, &file, "6").await.0?;
            assert_eq!(std::fs::read(&temp.0)?, b"123456");
            fs::open(ring, &temp.0, &new().write(true).truncate(true)).await?;
            assert_eq!(std::fs::read(&temp.0)?, b"");
            Test::Ok(())
        })?;
        for wrong in [new(), new().read(true).create(true), new().read(true).truncate(true), new().append(true).truncate(true)] {
            assert_eq!(refused(&temp.0, wrong), Some(ErrorKind::InvalidInput));
        }
        assert_eq!(refused("a\0b".as_ref(), new().read(true)), Some(ErrorKind::InvalidInput));
        assert_eq!(kind(block_on(ring, fs::statx_path(ring, "a\0b", 0))), Some(ErrorKind::InvalidInput));
        Ok(())
    })
}

#[test]
fn p12_a_file_nobody_waits_for_is_closed() -> Test {
    on_ring(|ring| {
        let temp = Temp::new("fifo");
        let path = std::ffi::CString::new(temp.0.as_os_str().as_encoded_bytes())?;
        // SAFETY: a plain call with a C string.
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
        let mut reader = File::from(OwnedFd::from(
            std::os::unix::fs::OpenOptionsExt::custom_flags(File::options().read(true), libc::O_NONBLOCK).open(&temp.0)?,
        ));
        let write = OpenOptions::new().write(true);
        // Dropped before the kernel looked at it, and after it completed.
        drop(fs::open(ring, &temp.0, &write));
        let done = fs::open(ring, &temp.0, &write);
        ring.submit()?;
        ring.park_timeout(Duration::from_millis(50))?;
        drop(done);
        ring.park_timeout(Duration::from_millis(50))?;
        // With a writer left this would be `WouldBlock`.
        assert_eq!(reader.read(&mut [0])?, 0);
        Ok(())
    })
}

#[test]
fn p46_p47_sync_and_statx() -> Test {
    on_ring(|ring| {
        let temp = Temp::with("statx", b"12345")?;
        block_on(ring, async {
            let file = fs::open(ring, &temp.0, &read_write()).await?;
            fs::write_at(ring, &file, "678", 5).await.0?;
            fs::fsync(ring, &file).await?;
            fs::fdatasync(ring, &file).await?;
            let (by_fd, by_path) = (fs::statx(ring, &file).await?, fs::statx_path(ring, &temp.0, 0).await?);
            assert_eq!((by_fd.stx_size, by_path.stx_size, by_fd.stx_ino), (8, 8, by_path.stx_ino));
            assert_eq!(kind(fs::statx_path(ring, "/no/such/file", 0).await), Some(ErrorKind::NotFound));
            let (reader, _writer) = pipe()?;
            let pipe = SharedFd::new(OwnedFd::from(reader));
            assert_eq!(errno(fs::fsync(ring, &pipe).await), Some(libc::EINVAL));
            Test::Ok(())
        })?;
        Ok(())
    })
}

/// The operations on files that own no buffer of a caller end when the ring closed while the kernel had them. Whether the kernel did what was
/// asked is not known then, and nothing it may still use is freed.
#[test]
fn what_has_no_buffer_ends_when_the_ring_closed_before_the_kernel_was_done() -> Test {
    /// These are done as soon as the kernel sees them: so it refuses what the shutdown submits.
    fn ended<O: Operation<Output = io::Result<T>>, T>(ring: Scheduler, operation: Op<O>, how: Lost) -> (bool, Poll<Option<ErrorKind>>) {
        faults::refuse(u32::MAX, libc::EAGAIN);
        let (woken, polled, _operation) = after_the_end(ring, operation, how);
        faults::refuse(0, 0);
        (woken, polled.map(kind))
    }
    let temp = Temp::with("lost", b"12345")?;
    for how in [Lost::Awaited, Lost::Aside, Lost::AsideLater] {
        let closed = (how != Lost::Aside, Poll::Ready(Some(ErrorKind::NotConnected)));
        let file = SharedFd::new(File::open(&temp.0)?);

        let ring = gives_up()?;
        let open = fs::open(&ring, &temp.0, &read_write());
        assert_eq!(ended(ring, open, how), closed, "open: {how:?}");

        let ring = gives_up()?;
        let sync = fs::fsync(&ring, &file);
        assert_eq!(ended(ring, sync, how), closed, "fsync: {how:?}");

        let ring = gives_up()?;
        let truncate = fs::ftruncate(&ring, &file, 1);
        assert_eq!(ended(ring, truncate, how), closed, "ftruncate: {how:?}");

        let ring = gives_up()?;
        let by_fd = fs::statx(&ring, &file);
        assert_eq!(ended(ring, by_fd, how), closed, "statx: {how:?}");

        let ring = gives_up()?;
        let by_path = fs::statx_path(&ring, &temp.0, 0);
        assert_eq!(ended(ring, by_path, how), closed, "statx of a path: {how:?}");

        let ring = gives_up()?;
        let number = file.as_raw_fd();
        let Ok(close) = file.close(&ring) else { panic!("the handles of the operations are let go: {how:?}") };
        assert_eq!(ended(ring, close, how), closed, "close: {how:?}");
        // The kernel never came to it, and nobody closes it a second time: whose number it is by then is not known.
        // SAFETY: a plain call, which closes what the test opened.
        assert_eq!(unsafe { libc::close(number) }, 0, "left open: {how:?}");
    }
    Ok(())
}
