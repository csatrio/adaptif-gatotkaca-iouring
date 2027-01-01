//! `read_file` against the real kernel.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    collections::HashSet,
    fs::File,
    io::{self, Write},
    ops::{Bound, RangeBounds},
    path::PathBuf,
    task::Poll,
    time::Duration,
};

use common::*;
use gatotkaca_iouring_contracts::work::Backlog;
use gatotkaca_iouring_core::ring::SharedFd;
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler};
use gatotkaca_iouring_streams::{BytesMut, read_file};

fn ring(chunk: u32) -> io::Result<Scheduler> {
    Scheduler::build(&GkRingBuilder::new().entries(16).file_chunk(chunk), ())
}

/// A file with `len` bytes that tell where they are, gone with the value.
struct Temporary(PathBuf, Vec<u8>);

impl Temporary {
    fn new(name: &str, len: usize) -> io::Result<Self> {
        let content: Vec<u8> = (0..len).map(|i| (i ^ i >> 8 ^ i >> 16) as u8).collect();
        let path = std::env::temp_dir().join(format!("gatotkaca-iouring-streams-{}-{name}", std::process::id()));
        std::fs::write(&path, &content)?;
        Ok(Self(path, content))
    }

    fn open(&self) -> io::Result<SharedFd> {
        File::open(&self.0).map(SharedFd::new)
    }
}

impl Drop for Temporary {
    fn drop(&mut self) {
        // What stays is a file in the directory for such.
        let _ = std::fs::remove_file(&self.0);
    }
}

async fn all(ring: &Scheduler, file: &SharedFd, range: impl RangeBounds<u64>) -> io::Result<Vec<u8>> {
    let mut all = Vec::new();
    let handler = async |chunk: &mut BytesMut| {
        assert!(!chunk.is_empty());
        all.extend_from_slice(chunk);
        io::Result::Ok(())
    };
    read_file(ring, file, range).for_each(handler).await?;
    Ok(all)
}

#[test]
fn a_file_comes_whole_and_in_order() -> Test {
    let file = Temporary::new("whole", 100_000)?;
    for chunk in [1 << 20, 100_000, 4096, 777] {
        let ring = ring(chunk)?;
        let got = block_on(&ring, all(&ring, &file.open()?, ..))?;
        assert!(got == file.1, "chunks of {chunk}: {} bytes", got.len());
    }
    Ok(())
}

#[test]
fn only_the_range_comes() -> Test {
    let (ring, file) = (ring(100)?, Temporary::new("range", 1000)?);
    let (fd, content) = (file.open()?, &file.1);
    block_on(&ring, async {
        assert_eq!(all(&ring, &fd, 5..=5).await?, content[5..=5]);
        assert_eq!(all(&ring, &fd, 150..650).await?, content[150..650]);
        assert_eq!(all(&ring, &fd, (Bound::Excluded(149), Bound::Unbounded)).await?, content[150..]);
        assert_eq!(all(&ring, &fd, 950..5000).await?, content[950..]);
        assert_eq!(all(&ring, &fd, ..=u64::MAX).await?, content[..]);
        #[expect(clippy::reversed_empty_ranges, reason = "it is what is tested")]
        for empty in [1000..2000, 7..7, 9..3] {
            assert_eq!(all(&ring, &fd, empty).await?, b"");
        }
        // No offset for the kernel.
        assert_eq!(kind(all(&ring, &fd, u64::MAX - 5..).await), Some(io::ErrorKind::InvalidInput));
        Test::Ok(())
    })
}

#[test]
fn memory_is_used_again_unless_a_chunk_is_kept() -> Test {
    let (ring, file) = (ring(1000)?, Temporary::new("again", 100_000)?);
    let fd = file.open()?;
    block_on(&ring, async {
        let (mut places, mut chunks) = (HashSet::new(), read_file(&ring, &fd, ..));
        while let Some(chunk) = chunks.next().await? {
            places.insert(chunk.as_ptr());
        }
        assert_eq!(places.len(), 2, "one is read into while the other is lent");

        let (mut kept, mut chunks, mut number) = (Vec::new(), read_file(&ring, &fd, ..), 0);
        while let Some(chunk) = chunks.next().await? {
            number += 1;
            // Each way to take one: its bytes, a part of them, or the whole buffer.
            kept.push(match number % 3 {
                0 => chunk.split(),
                1 => chunk.split_to(chunk.len() / 2),
                _ => std::mem::take(chunk),
            });
            if number % 3 == 1 {
                kept.push(chunk.split());
            }
        }
        assert!(kept.concat() == file.1, "nothing was written over a chunk that was kept");
        Test::Ok(())
    })
}

#[test]
fn a_file_that_grows_while_it_is_read_has_no_gap() -> Test {
    let (ring, file) = (ring(100)?, Temporary::new("grows", 1050)?);
    let mut more = File::options().append(true).open(&file.0)?;
    let fd = file.open()?;
    block_on(&ring, async {
        let (mut got, mut chunks) = (Vec::new(), read_file(&ring, &fd, ..));
        while let Some(chunk) = chunks.next().await? {
            got.extend_from_slice(chunk);
            // After the read that was short, while the next that would tell the end is not submitted yet.
            if chunk.len() == 50 && got.len() < 2000 {
                more.write_all(&[9; 1000])?;
            }
        }
        assert_eq!(got, [&file.1[..], &[9; 1000][..]].concat());
        more.write_all(b"more")?;
        let end = poll_once(&mut std::pin::pin!(chunks.next())).map(|chunk| chunk.map(|chunk| chunk.is_none()));
        assert!(matches!(end, Poll::Ready(Ok(true))), "it stays at its end, without another read");
        Test::Ok(())
    })
}

#[test]
fn an_error_is_told_and_the_next_call_tries_again() -> Test {
    let (ring, file) = (ring(100)?, Temporary::new("error", 1000)?);
    let fd = SharedFd::new(File::options().write(true).open(&file.0)?);
    block_on(&ring, async {
        let mut chunks = read_file(&ring, &fd, ..);
        for _ in 0..2 {
            assert_eq!(chunks.next().await.err().and_then(|error| error.raw_os_error()), Some(libc::EBADF));
        }
        let mut count = 0;
        let stopped = read_file(&ring, &file.open()?, ..).for_each(async |_| {
            count += 1;
            if count == 3 { Err(io::Error::from(io::ErrorKind::Other)) } else { Ok(()) }
        });
        assert_eq!((kind(stopped.await), count), (Some(io::ErrorKind::Other), 3));
        Test::Ok(())
    })
}

#[test]
fn a_dropped_reader_gives_everything_back() -> Test {
    let (ring, file) = (ring(100)?, Temporary::new("dropped", 100_000)?);
    let fd = file.open()?;
    let mut chunks = read_file(&ring, &fd, ..);
    // The future of a call can go at any time.
    assert!(poll_once(&mut std::pin::pin!(chunks.next())).is_pending());
    let mut got = Vec::new();
    for _ in 0..20 {
        block_on(&ring, async {
            if let Some(chunk) = chunks.next().await? {
                got.extend_from_slice(chunk);
            }
            io::Result::Ok(())
        })?;
        // Started and dropped: what it would have brought comes with the next.
        let _ = poll_once(&mut std::pin::pin!(async {
            if let Ok(Some(chunk)) = chunks.next().await {
                got.extend_from_slice(chunk);
            }
        }));
    }
    assert!(got.len() >= 2000 && got[..] == file.1[..got.len()]);
    drop(chunks);
    ring.submit()?;
    while !matches!(ring.park_timeout(Duration::from_millis(5)), Ok(()) if ring.backlog() == Backlog::default()) {}
    assert!(fd.try_into_owned().is_ok(), "nobody else has the file");
    Ok(())
}
