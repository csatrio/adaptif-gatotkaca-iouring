//! `fs::File` against the real kernel: what `as_std_file.rs` does not compare with random calls.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    fs::{FileTimes, Permissions, TryLockError},
    io::{self, ErrorKind, Write as _},
    os::{
        fd::{AsFd as _, AsRawFd as _, OwnedFd},
        unix::fs::{FileTypeExt as _, MetadataExt as _, PermissionsExt as _, symlink},
    },
    path::{Path, PathBuf},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use common::*;
use gatotkaca_iouring_core::ring::Handle;
use gatotkaca_iouring_scheduler::{
    GkRingBuilder, Scheduler,
    timers::{sleep, timeout},
};
use gatotkaca_iouring_streams::{
    BytesMut, Pool,
    fs::{File, OpenOptions},
    read_file,
};

/// A path of its own for each test, removed at the end.
struct Temp(PathBuf);

impl Temp {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("gatotkaca-streams-fs-{}-{name}", std::process::id()));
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

/// Every combination of the options opens, creates, empties or refuses as in the standard library.
#[test]
fn opening_is_that_of_the_standard_library() -> Test {
    on_ring(|ring| {
        for bits in 0..64 {
            for there in [false, true] {
                let set = |bit: u32| bits >> bit & 1 == 1;
                let (std, ours) = (Temp::new("open-std"), Temp::new("open-ours"));
                if there {
                    std::fs::write(&std.0, "content")?;
                    std::fs::write(&ours.0, "content")?;
                }
                macro_rules! options {
                    ($new:expr) => {{
                        let mut options = $new;
                        options.read(set(0)).write(set(1)).append(set(2)).truncate(set(3)).create(set(4)).create_new(set(5));
                        options
                    }};
                }
                let expected = options!(std::fs::OpenOptions::new()).open(&std.0).map(drop);
                let got = block_on(ring, options!(OpenOptions::new()).open(ring, &ours.0)).map(drop);
                let left = |path: &Path| std::fs::read(path).ok();
                assert_eq!((kind(got), left(&ours.0)), (kind(expected), left(&std.0)), "{bits:06b}, there: {there}");
            }
        }
        Ok(())
    })
}

#[test]
fn the_ways_to_make_a_file() -> Test {
    on_ring(|ring| {
        let temp = Temp::new("make");
        block_on(ring, async {
            assert_eq!(kind(File::open(ring, &temp.0).await), Some(ErrorKind::NotFound));
            let file = File::create_new(ring, &temp.0).await?;
            file.write_all("made").await.0?;
            file.rewind()?;
            assert_eq!(file.read(Vec::with_capacity(9)).await.1, b"made", "it can be read too");
            assert_eq!(kind(File::create_new(ring, &temp.0).await), Some(ErrorKind::AlreadyExists));

            let file = File::open(ring, &temp.0).await?;
            assert_eq!(errno(file.write("x").await.0), Some(libc::EBADF));
            let file = File::create(ring, &temp.0).await?;
            assert_eq!(file.metadata().await?.len(), 0);
            assert_eq!(errno(file.read(vec![0; 1]).await.0), Some(libc::EBADF));
            assert_eq!(kind(File::open(ring, "a\0b").await), Some(ErrorKind::InvalidInput));

            let private = Temp::new("make-private");
            File::options().write(true).create(true).mode(0o600).open(ring, &private.0).await?;
            assert_eq!(std::fs::metadata(&private.0)?.permissions().mode() & 0o777, 0o600);
            let refused = File::options().read(true).custom_flags(libc::O_DIRECTORY).open(ring, &private.0).await;
            assert_eq!(kind(refused), Some(ErrorKind::NotADirectory));
            Test::Ok(())
        })
    })
}

#[test]
fn metadata_is_that_of_the_standard_library() -> Test {
    on_ring(|ring| {
        let (file, fifo, link) = (Temp::with("metadata", b"12345")?, Temp::new("metadata-fifo"), Temp::new("metadata-link"));
        let path = std::ffi::CString::new(fifo.0.as_os_str().as_encoded_bytes())?;
        // SAFETY: a plain call with a C string.
        assert_eq!(unsafe { libc::mkfifo(path.as_ptr(), 0o640) }, 0);
        symlink(&file.0, &link.0)?;
        // Before 1970, and with a part of a second.
        let early = UNIX_EPOCH - Duration::from_millis(12_300);
        std::fs::File::options().write(true).open(&file.0)?.set_modified(early)?;
        let paths = [&file.0, &fifo.0, &link.0, Path::new("/"), Path::new("/dev/null"), Path::new("/proc/self/maps")];
        for path in paths {
            // Only to ask about it: a pipe would wait for its other end.
            let flags = libc::O_PATH | libc::O_NOFOLLOW;
            let ours = block_on(ring, async { File::options().read(true).custom_flags(flags).open(ring, path).await?.metadata().await })?;
            let std = std::fs::symlink_metadata(path)?;
            macro_rules! same {
                ($($name:ident),*) => {$(assert_eq!(ours.$name(), std.$name(), "{}: {path:?}", stringify!($name));)*};
            }
            same!(is_dir, is_file, is_symlink, permissions, dev, ino, mode, nlink, uid, gid, rdev, size, len, blksize, blocks);
            // What `/proc` says is the time it was asked.
            if !path.starts_with("/proc") {
                same!(atime, atime_nsec, mtime, mtime_nsec, ctime, ctime_nsec);
                assert_eq!((ours.modified()?, ours.accessed()?), (std.modified()?, std.accessed()?), "{path:?}");
                assert_eq!(ours.created().map_err(|error| error.kind()), std.created().map_err(|error| error.kind()), "{path:?}");
            }
            let (ours, std) = (ours.file_type(), std.file_type());
            macro_rules! same_type {
                ($($name:ident),*) => {$(assert_eq!(ours.$name(), std.$name(), "{}: {path:?}", stringify!($name));)*};
            }
            same_type!(is_dir, is_file, is_symlink, is_block_device, is_char_device, is_fifo, is_socket);
        }
        let ours = block_on(ring, async { File::open(ring, &file.0).await?.metadata().await })?;
        assert_eq!(ours.modified()?, early);
        Ok(())
    })
}

#[test]
fn what_can_be_set() -> Test {
    on_ring(|ring| {
        let temp = Temp::with("set", b"content")?;
        block_on(ring, async {
            let file = File::options().read(true).write(true).open(ring, &temp.0).await?;
            file.set_permissions(Permissions::from_mode(0o400))?;
            let day = |n: u64| UNIX_EPOCH + Duration::from_secs(n * 86_400);
            file.set_times(FileTimes::new().set_accessed(day(1)).set_modified(day(2)))?;
            let metadata = file.metadata().await?;
            assert_eq!((metadata.permissions().mode() & 0o777, metadata.permissions().readonly()), (0o400, true));
            assert_eq!((metadata.accessed()?, metadata.modified()?), (day(1), day(2)));
            file.set_modified(day(3))?;
            assert_eq!(file.metadata().await?.modified()?, day(3));
            assert!(file.metadata().await?.created().is_ok_and(|time| time <= SystemTime::now() + Duration::from_secs(1)));
            assert!(format!("{file:?}").contains("streams-fs"), "as the standard library shows one: {file:?}");
            Test::Ok(())
        })
    })
}

/// A file whose size says nothing, one that is long, and one that is appended to what was there.
#[test]
fn all_of_a_file() -> Test {
    on_ring(|ring| {
        let content: Vec<u8> = (0..700_001_u32).map(|i| (i ^ i >> 8) as u8).collect();
        let temp = Temp::with("all", &content)?;
        block_on(ring, async {
            let (count, version) = File::open(ring, "/proc/version").await?.read_to_string(String::new()).await;
            assert_eq!((count?, version), (std::fs::read("/proc/version")?.len(), std::fs::read_to_string("/proc/version")?));

            let file = File::open(ring, &temp.0).await?;
            let (count, all) = file.read_to_end(b"before".to_vec()).await;
            assert_eq!(count?, content.len());
            assert!(all[..6] == b"before"[..] && all[6..] == content[..]);
            assert_eq!(all.capacity(), 6 + content.len() + 1, "room was made once");
            file.rewind()?;
            let (error, text) = file.read_to_string("before".to_owned()).await;
            assert_eq!((kind(error), text.as_str()), (Some(ErrorKind::InvalidData), "before"));
            assert_eq!(file.stream_position()?, content.len() as u64);
            Test::Ok(())
        })
    })
}

#[test]
fn many_at_once_at_offsets() -> Test {
    on_ring(|ring| {
        let temp = Temp::new("offsets");
        block_on(ring, async {
            let file = File::create_new(ring, &temp.0).await?;
            // More than the ring has slots for.
            let mut writes: Vec<_> = (0..40_u8).map(|n| Box::pin(file.write_all_at(vec![n; 1000], u64::from(n) * 1000))).collect();
            std::future::poll_fn(|cx| {
                writes.retain_mut(|write| !matches!(write.as_mut().poll(cx), std::task::Poll::Ready((Ok(()), _))));
                if writes.is_empty() { std::task::Poll::Ready(()) } else { std::task::Poll::Pending }
            })
            .await;
            drop(writes);
            let (result, buf) = file.read_exact_at(vec![0; 3000], 20_500).await;
            result?;
            assert!(buf == [vec![20; 500], vec![21; 1000], vec![22; 1000], vec![23; 500]].concat());
            assert_eq!(file.stream_position()?, 0, "it is not used");
            Test::Ok(())
        })
    })
}

#[test]
fn files_are_streams_of_chunks() -> Test {
    on_ring(|ring| {
        let content = [7; 300_000];
        let temp = Temp::with("chunks", &content)?;
        block_on(ring, async {
            let file = File::open(ring, &temp.0).await?;
            let mut count = 0;
            read_file(ring, &file, ..)
                .for_each(async |chunk: &mut BytesMut| {
                    count += chunk.len();
                    io::Result::Ok(())
                })
                .await?;
            assert_eq!((count, file.stream_position()?), (content.len(), 0));

            let (reader, mut writer) = pipe()?;
            writer.write_all(b"through a pipe")?;
            drop(writer);
            let pipe = File::from_std(ring, OwnedFd::from(reader).into());
            let pool = Pool::new(ring, 77)?;
            let mut chunks = pool.read(&pipe);
            assert_eq!(chunks.next().await?.map(|chunk| chunk.split()).as_deref(), Some(&b"through a pipe"[..]));
            assert!(chunks.next().await?.is_none());
            Test::Ok(())
        })
    })
}

#[test]
fn a_pipe_has_no_position_and_is_read_as_it_comes() -> Test {
    on_ring(|ring| {
        let (reader, writer) = pipe()?;
        let file = |fd: OwnedFd| File::from_std(ring, fd.into());
        let (reader, writer) = (file(reader.into()), file(writer.into()));
        block_on(ring, async {
            assert_eq!(errno(reader.stream_position()), Some(libc::ESPIPE));
            // The read waits, and the thread does not: the same task writes meanwhile.
            let mut read = Box::pin(reader.read_to_string(String::new()));
            assert!(poll_once(&mut read).is_pending());
            sleep::<Handle>(ring, Duration::from_millis(5)).await?;
            assert!(poll_once(&mut read).is_pending());
            writer.write_all("one ").await.0?;
            writer.write_vectored(vec!["two ", "three"]).await.0?;
            drop(writer);
            let (count, text) = read.await;
            assert_eq!((count?, text.as_str()), (13, "one two three"));
            Test::Ok(())
        })
    })
}

#[test]
fn handles_and_descriptors() -> Test {
    on_ring(|ring| {
        let temp = Temp::with("handles", b"abcdef")?;
        block_on(ring, async {
            let file = File::open(ring, &temp.0).await?;
            let (handle, other) = (file.clone(), file.try_clone()?);
            assert_eq!(handle.as_raw_fd(), file.as_raw_fd());
            assert_ne!(other.as_fd().as_raw_fd(), file.as_raw_fd());
            for (file, expected) in [(&file, b"ab"), (&handle, b"cd"), (&other, b"ef")] {
                assert_eq!(&file.read(vec![0; 2]).await.1, expected, "they share the position");
            }
            let Err(file) = file.into_std() else { panic!("there is another handle") };
            let Err(file) = file.close() else { panic!("there is another handle") };
            drop(handle);
            let Ok(std) = file.into_std() else { panic!("it is the only one") };
            assert_eq!(io::read_to_string(std)?, "", "at the end");

            let number = other.as_raw_fd();
            let Ok(close) = other.close() else { panic!("it is the only one") };
            close.await?;
            assert!(!Path::new(&format!("/proc/self/fd/{number}")).exists_as(&temp.0));
            Test::Ok(())
        })
    })
}

/// Whether a link still leads to a file: a closed number can belong to another test by now.
trait ExistsAs {
    fn exists_as(&self, target: &Path) -> bool;
}

impl ExistsAs for Path {
    fn exists_as(&self, target: &Path) -> bool {
        std::fs::read_link(self).is_ok_and(|path| path == target)
    }
}

/// Two tasks of one thread: if `lock` blocked it, or tried without a pause, the other could never let go.
async fn waits_for_a_lock(ring: &Handle, path: &Path) -> Test {
    let (first, second) = (File::open(ring, path).await?, File::open(ring, path).await?);
    first.lock().await?;
    assert!(matches!(second.try_lock(), Err(TryLockError::WouldBlock)));
    assert!(matches!(second.try_lock_shared(), Err(TryLockError::WouldBlock)));

    let mut waits = Box::pin(second.lock());
    assert!(poll_once(&mut waits).is_pending());
    sleep(ring, Duration::from_millis(5)).await?;
    assert!(poll_once(&mut waits).is_pending());
    first.unlock()?;
    timeout(ring, Duration::from_secs(5), waits).await??;
    assert!(matches!(first.try_lock(), Err(TryLockError::WouldBlock)));

    // Given up by a limit of time, and nothing is left of it: the second lets go, and the lock is free.
    let limited = timeout(ring, Duration::from_millis(15), first.lock_shared()).await;
    assert_eq!(kind(limited), Some(ErrorKind::TimedOut));
    second.unlock()?;
    let third = File::open(ring, path).await?;
    third.try_lock()?;
    third.unlock()?;

    first.lock_shared().await?;
    second.lock_shared().await?;
    assert!(matches!(third.try_lock(), Err(TryLockError::WouldBlock)));
    Ok(())
}

#[test]
fn a_lock_is_waited_for_without_blocking_the_thread() -> Test {
    let temp = Temp::with("lock", b"")?;
    for (retry, tick) in [(10, 1), (1, 1), (0, 1), (0, 0)] {
        let (retry, tick) = (Duration::from_millis(retry), Duration::from_millis(tick));
        let ring = Scheduler::build(&GkRingBuilder::new().entries(8).lock_retry(retry).timer_tick(tick), ())?;
        block_on(&ring, waits_for_a_lock(&ring, &temp.0))?;
    }
    Ok(())
}

#[test]
fn a_ring_that_is_closed_ends_what_begins_after_it() -> Test {
    let temp = Temp::with("closed", b"content")?;
    let ring = Scheduler::new(8)?;
    let handle: Handle = (*ring).clone();
    let file = block_on(&ring, File::open(&ring, &temp.0))?;
    drop(ring);
    let end = |mut call: std::pin::Pin<Box<dyn Future<Output = Option<ErrorKind>> + '_>>| poll_once(&mut call);
    let closed = std::task::Poll::Ready(Some(ErrorKind::NotConnected));
    assert_eq!(end(Box::pin(async { kind(File::open(&handle, &temp.0).await) })), closed);
    assert_eq!(end(Box::pin(async { kind(file.read(vec![0; 4]).await.0) })), closed);
    assert_eq!(end(Box::pin(async { kind(file.read_to_end(Vec::new()).await.0) })), closed);
    assert_eq!(end(Box::pin(async { kind(file.write_all("x").await.0) })), closed);
    assert_eq!(end(Box::pin(async { kind(file.sync_all().await) })), closed);
    assert_eq!(end(Box::pin(async { kind(file.set_len(0).await) })), closed);
    assert_eq!(end(Box::pin(async { kind(file.metadata().await) })), closed);
    Ok(())
}
