//! Files on a real ring: rows P12 and P40 to P47 of docs/PARITY.md.
#![cfg(all(feature = "fs", not(miri)))] // io_uring is a system call miri does not know.

mod common;

use std::{
    fs::File,
    io::{ErrorKind, Read as _},
    os::fd::{AsRawFd, OwnedFd},
    path::PathBuf,
    time::Duration,
};

use common::*;
use gk_ring_core::{
    buf::IoBufMut,
    fs::{self, OpenOptions},
    ring::SharedFd,
};
use gk_ring_scheduler::Scheduler;

/// A path of its own for each test, removed at the end.
struct Temp(PathBuf);

impl Temp {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("adaptif-gatotkaca-iouring-{}-{name}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        Self(path)
    }

    fn with(name: &str, content: &[u8]) -> Self {
        let temp = Self::new(name);
        std::fs::write(&temp.0, content).unwrap();
        temp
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
fn p40_p43_reads_and_writes_at_an_offset() {
    let (ring, temp) = (Scheduler::new(8).unwrap(), Temp::with("offset", b"hello world"));
    block_on(&ring, async {
        let file = fs::open(&ring, &temp.0, &read_write()).await.unwrap();
        let (n, data) = fs::write_at(&ring, &file, "W", 6).await;
        assert_eq!((n.unwrap(), data), (1, "W"));
        let mut buf = Vec::with_capacity(64);
        buf.extend_from_slice(b"some old bytes that are longer");
        let (n, buf) = fs::read_at(&ring, &file, buf, 4).await;
        assert_eq!((n.unwrap(), buf.as_slice()), (7, &b"o World"[..]));
        let (n, buf) = fs::read_at(&ring, &file, buf.into_slice_mut(2..4), 0).await;
        assert_eq!((n.unwrap(), buf.into_inner().as_slice()), (2, &b"o he"[..]));
        let (n, buf) = fs::read_at(&ring, &file, vec![1u8; 4], 100).await;
        assert_eq!((n.unwrap(), buf.len()), (0, 0), "past the end");
        for offset in [i64::MAX as u64 + 1, u64::MAX] {
            let (error, buf) = fs::read_at(&ring, &file, vec![1u8; 4], offset).await;
            assert_eq!((error.unwrap_err().kind(), buf), (ErrorKind::InvalidInput, vec![1u8; 4]));
            assert_eq!(fs::write_at(&ring, &file, "x", offset).await.0.unwrap_err().kind(), ErrorKind::InvalidInput);
        }
    });
}

#[test]
fn p41_reads_and_writes_at_the_file_position() {
    let (ring, temp) = (Scheduler::new(8).unwrap(), Temp::with("position", b"abcdef"));
    block_on(&ring, async {
        let file = fs::open(&ring, &temp.0, &read_write()).await.unwrap();
        assert_eq!(fs::read(&ring, &file, vec![0u8; 2]).await.1, b"ab");
        assert_eq!(fs::write(&ring, &file, "XY").await.0.unwrap(), 2);
        assert_eq!(fs::read(&ring, &file, vec![0u8; 9]).await.1, b"ef");
    });
    assert_eq!(std::fs::read(&temp.0).unwrap(), b"abXYef");
}

#[test]
fn p42_a_buffer_of_4_gib_is_read_into() {
    let (ring, temp) = (Scheduler::new(8).unwrap(), Temp::with("large", b"content"));
    let file = SharedFd::new(File::open(&temp.0).unwrap());
    // Only address space: the pages are never touched.
    let (n, buf) = block_on(&ring, fs::read_at(&ring, &file, Vec::with_capacity(1 << 32), 0));
    assert_eq!((n.unwrap(), buf.as_slice()), (7, &b"content"[..]));
}

#[test]
fn p44_p45_opening() {
    let (ring, temp) = (Scheduler::new(8).unwrap(), Temp::new("open"));
    let new = OpenOptions::new;
    let kind = |path: &std::path::Path, options: OpenOptions| block_on(&ring, fs::open(&ring, path, &options)).unwrap_err().kind();
    assert_eq!(kind(&temp.0, new().read(true)), ErrorKind::NotFound);
    let file = block_on(&ring, fs::open(&ring, &temp.0, &new().write(true).create_new(true).mode(0o600))).unwrap();
    // SAFETY: a plain call on an open file.
    assert_eq!(unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETFD) }, libc::FD_CLOEXEC);
    assert_eq!(std::os::unix::fs::PermissionsExt::mode(&std::fs::metadata(&temp.0).unwrap().permissions()) & 0o777, 0o600);
    assert_eq!(kind(&temp.0, new().write(true).create_new(true)), ErrorKind::AlreadyExists);
    std::fs::write(&temp.0, "12345").unwrap();
    block_on(&ring, async {
        let file = fs::open(&ring, &temp.0, &new().append(true)).await.unwrap();
        fs::write(&ring, &file, "6").await.0.unwrap();
        assert_eq!(std::fs::read(&temp.0).unwrap(), b"123456");
        fs::open(&ring, &temp.0, &new().write(true).truncate(true)).await.unwrap();
        assert_eq!(std::fs::read(&temp.0).unwrap(), b"");
    });
    for wrong in [new(), new().read(true).create(true), new().read(true).truncate(true), new().append(true).truncate(true)] {
        assert_eq!(kind(&temp.0, wrong), ErrorKind::InvalidInput);
    }
    assert_eq!(kind("a\0b".as_ref(), new().read(true)), ErrorKind::InvalidInput);
    assert_eq!(block_on(&ring, fs::statx_path(&ring, "a\0b", 0)).err().unwrap().kind(), ErrorKind::InvalidInput);
}

#[test]
fn p12_a_file_nobody_waits_for_is_closed() {
    let (ring, temp) = (Scheduler::new(8).unwrap(), Temp::new("fifo"));
    let path = std::ffi::CString::new(temp.0.to_str().unwrap()).unwrap();
    // SAFETY: a plain call with a C string.
    assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o600) }, 0);
    let mut reader = File::from(OwnedFd::from(
        std::os::unix::fs::OpenOptionsExt::custom_flags(File::options().read(true), libc::O_NONBLOCK).open(&temp.0).unwrap(),
    ));
    let write = OpenOptions::new().write(true);
    // Dropped before the kernel looked at it, and after it completed.
    drop(fs::open(&ring, &temp.0, &write));
    let done = fs::open(&ring, &temp.0, &write);
    ring.submit().unwrap();
    ring.park_timeout(Duration::from_millis(50)).unwrap();
    drop(done);
    ring.park_timeout(Duration::from_millis(50)).unwrap();
    // With a writer left this would be `WouldBlock`.
    assert_eq!(reader.read(&mut [0]).unwrap(), 0);
}

#[test]
fn p46_p47_sync_and_statx() {
    let (ring, temp) = (Scheduler::new(8).unwrap(), Temp::with("statx", b"12345"));
    block_on(&ring, async {
        let file = fs::open(&ring, &temp.0, &read_write()).await.unwrap();
        fs::write_at(&ring, &file, "678", 5).await.0.unwrap();
        fs::fsync(&ring, &file).await.unwrap();
        fs::fdatasync(&ring, &file).await.unwrap();
        let (by_fd, by_path) = (fs::statx(&ring, &file).await.unwrap(), fs::statx_path(&ring, &temp.0, 0).await.unwrap());
        assert_eq!((by_fd.stx_size, by_path.stx_size, by_fd.stx_ino), (8, 8, by_path.stx_ino));
        assert_eq!(fs::statx_path(&ring, "/no/such/file", 0).await.err().unwrap().kind(), ErrorKind::NotFound);
        let (reader, _writer) = pipe();
        let pipe = SharedFd::new(OwnedFd::from(reader));
        assert_eq!(fs::fsync(&ring, &pipe).await.unwrap_err().raw_os_error(), Some(libc::EINVAL));
    });
}
