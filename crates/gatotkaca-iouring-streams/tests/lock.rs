//! `fs::FileLock`: who is kept out, for how long, and that the lock is that of the path.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    fs::TryLockError,
    io::ErrorKind,
    os::{fd::AsRawFd, unix::fs::PermissionsExt as _},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering::SeqCst},
    },
    time::Duration,
};

use common::*;
use gatotkaca_iouring_core::ring::Handle;
use gatotkaca_iouring_scheduler::{
    GkRingBuilder, Scheduler,
    timers::{sleep, timeout},
};
use gatotkaca_iouring_streams::fs::{File, FileLock};

/// A path of its own for each test, with nothing there, and nothing left at the end.
struct Temp(PathBuf);

impl Temp {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("gatotkaca-streams-lock-{}-{name}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        Self(path)
    }
}

impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Whether the lock is free, asked without the ring: nothing that is in flight there moves on by it.
fn is_free(path: &Path) -> Test<bool> {
    let file = std::fs::File::options().write(true).open(path)?;
    // SAFETY: integers only, for which zero is a value.
    let mut region: libc::flock64 = unsafe { std::mem::zeroed() };
    region.l_type = libc::F_WRLCK as libc::c_short;
    // SAFETY: a plain call, which fills in the region.
    assert_eq!(unsafe { libc::fcntl(file.as_raw_fd(), libc::F_OFD_GETLK, &raw mut region) }, 0);
    Ok(region.l_type == libc::F_UNLCK as libc::c_short)
}

/// The lock of a process on the byte that SQLite and its kind lock, as another program takes it.
fn lock_a_byte(file: &std::fs::File) -> bool {
    // SAFETY: integers only, for which zero is a value.
    let mut region: libc::flock = unsafe { std::mem::zeroed() };
    (region.l_type, region.l_start, region.l_len) = (libc::F_WRLCK as libc::c_short, 0x4000_0001, 1);
    // SAFETY: a plain call, which reads the region.
    unsafe { libc::fcntl(file.as_raw_fd(), libc::F_SETLK, &raw const region) == 0 }
}

fn is_held(result: Result<FileLock, TryLockError>) -> bool {
    matches!(result, Err(TryLockError::WouldBlock))
}

#[test]
fn only_one_has_it_until_it_is_dropped() -> Test {
    on_ring(|ring| {
        let temp = Temp::new("one");
        block_on(ring, async {
            let lock = FileLock::try_lock(ring, &temp.0).await?;
            lock.file().write_all("mine").await.0?;
            assert!(is_held(FileLock::try_lock(ring, &temp.0).await));
            // With a lock of the process this would let go of it.
            drop(std::fs::File::open(&temp.0)?);
            drop(File::open(ring, &temp.0).await?);
            assert!(is_held(FileLock::try_lock(ring, &temp.0).await));
            assert!(!lock_a_byte(&std::fs::File::options().write(true).open(&temp.0)?), "another program is kept out");
            drop(lock);

            let other = std::fs::File::options().write(true).open(&temp.0)?;
            assert!(lock_a_byte(&other));
            assert!(is_held(FileLock::try_lock(ring, &temp.0).await), "and keeps us out");
            drop(other);
            let lock = FileLock::try_lock(ring, &temp.0).await?;
            lock.file().rewind()?;
            assert_eq!(lock.file().read_to_string(String::new()).await.1, "mine", "the file was not emptied");
            Test::Ok(())
        })
    })
}

#[test]
fn who_waits_leaves_the_thread_to_others() -> Test {
    on_ring(|ring| {
        let temp = Temp::new("waits");
        block_on(ring, async {
            let first = FileLock::lock(ring, &temp.0).await?;
            let limited = timeout::<Handle, _>(ring, Duration::from_millis(25), FileLock::lock(ring, &temp.0)).await;
            assert!(limited.is_err_and(|error| error.kind() == ErrorKind::TimedOut));
            let mut second = Box::pin(FileLock::lock(ring, &temp.0));
            assert!(poll_once(&mut second).is_pending());
            sleep::<Handle>(ring, Duration::from_millis(5)).await?;
            assert!(poll_once(&mut second).is_pending());
            drop(first);
            let second = timeout::<Handle, _>(ring, Duration::from_secs(5), second).await??;
            assert!(is_held(FileLock::try_lock(ring, &temp.0).await));
            drop(second);
            assert!(is_free(&temp.0)?);
            Test::Ok(())
        })
    })
}

#[test]
fn the_options_are_those_of_the_caller() -> Test {
    on_ring(|ring| {
        let temp = Temp::new("options");
        block_on(ring, async {
            let open = File::options().write(true).open_locked(ring, &temp.0).await;
            assert_eq!(kind(open), Some(ErrorKind::NotFound), "not created unless asked for");
            let lock = File::options().append(true).create(true).mode(0o600).open_locked(ring, &temp.0).await?;
            assert_eq!(lock.file().metadata().await?.permissions().mode() & 0o777, 0o600);
            lock.file().write_all("one").await.0?;
            lock.file().write_all_at(" two", 0).await.0?;
            // While another has it, and while nobody has.
            for _ in 0..2 {
                let mut options = File::options();
                let refused = options.write(true).truncate(true).open_locked(ring, &temp.0);
                let refused = timeout::<Handle, _>(ring, Duration::from_secs(1), refused).await?;
                assert_eq!((kind(refused), std::fs::read(&temp.0)?), (Some(ErrorKind::InvalidInput), b"one two".to_vec()));
            }
            drop(lock);
            let only_read = File::options().read(true).try_open_locked(ring, &temp.0).await;
            assert!(matches!(only_read, Err(TryLockError::Error(error)) if error.raw_os_error() == Some(libc::EBADF)));
            drop(File::options().write(true).truncate(true).truncate(false).open_locked(ring, &temp.0).await?);
            Test::Ok(())
        })
    })
}

/// An operation in flight, or a clone, is somebody who can still write.
#[test]
fn it_lasts_until_nobody_can_write_any_more() -> Test {
    on_ring(|ring| {
        let temp = Temp::new("lasts");
        let lock = block_on(ring, FileLock::lock(ring, &temp.0))?;
        {
            let mut write = Box::pin(lock.file().write_all("late"));
            assert!(poll_once(&mut write).is_pending());
        }
        drop(lock);
        assert!(!is_free(&temp.0)?, "the write was given up, but the kernel did not come to it yet");
        for _ in 0..10 {
            ring.park_timeout(Duration::from_millis(1))?;
        }
        assert!(is_free(&temp.0)?);

        let lock = block_on(ring, FileLock::lock(ring, &temp.0))?;
        let clone = lock.file().clone();
        drop(lock);
        assert!(!is_free(&temp.0)?);
        drop(clone);
        assert!(is_free(&temp.0)?);
        Ok(())
    })
}

/// The file goes, or another takes its place, after it was opened and before the lock is there.
#[test]
fn a_lock_of_a_file_that_the_path_no_longer_names_is_not_handed_out() -> Test {
    on_ring(|ring| {
        let temp = Temp::new("replaced");
        for replaced in [false, true] {
            std::fs::write(&temp.0, "old")?;
            let mut tries = Box::pin(FileLock::try_lock(ring, &temp.0));
            assert!(poll_once(&mut tries).is_pending());
            // The open is done now, and nobody has looked at it.
            for _ in 0..10 {
                ring.park_timeout(Duration::from_millis(1))?;
            }
            std::fs::remove_file(&temp.0)?;
            if replaced {
                std::fs::write(&temp.0, "new")?;
            }
            assert!(is_held(block_on(ring, tries)), "replaced: {replaced}");
        }
        // Who waits goes on with what is there.
        let lock = block_on(ring, FileLock::lock(ring, &temp.0))?;
        let mut waits = Box::pin(FileLock::lock(ring, &temp.0));
        assert!(poll_once(&mut waits).is_pending());
        block_on(ring, lock.remove())?;
        assert!(!temp.0.exists());
        let lock = block_on(ring, waits)?;
        assert!(temp.0.exists() && !is_free(&temp.0)?);
        drop(lock);
        Ok(())
    })
}

#[test]
fn a_removal_that_is_given_up_has_the_lock_until_it_is_decided() -> Test {
    on_ring(|ring| {
        let temp = Temp::new("given-up");
        let lock = block_on(ring, FileLock::lock(ring, &temp.0))?;
        let mut remove = Box::pin(lock.remove());
        assert!(poll_once(&mut remove).is_pending());
        drop(remove);
        assert!(!is_free(&temp.0)?, "the file can still go: nobody else may have it");
        for _ in 0..10 {
            ring.park_timeout(Duration::from_millis(1))?;
        }
        assert!(!temp.0.exists() || is_free(&temp.0)?);
        drop(block_on(ring, FileLock::try_lock(ring, &temp.0))?);
        Ok(())
    })
}

#[test]
fn a_closed_ring_gives_no_lock_and_keeps_none() -> Test {
    let (temp, ring) = (Temp::new("closed"), Scheduler::new(8)?);
    let handle: Handle = (*ring).clone();
    let lock = block_on(&ring, FileLock::lock(&ring, &temp.0))?;
    drop(ring);
    let closed = |result| matches!(result, std::task::Poll::Ready(Some(ErrorKind::NotConnected)));
    assert!(closed(poll_once(&mut Box::pin(async { kind(FileLock::lock(&handle, &temp.0).await) }))));
    assert!(!is_free(&temp.0)?);
    assert!(closed(poll_once(&mut Box::pin(async { kind(lock.remove().await) }))), "it was not removed");
    assert!(is_free(&temp.0)?);
    Ok(())
}

/// Threads that take it, let go of it or remove the file, and give up waiting at times: never are two inside.
#[test]
fn many_threads_are_inside_one_at_a_time() -> Test {
    const THREADS: u32 = 6;
    const ROUNDS: u32 = 60;
    let temp = Arc::new(Temp::new("threads"));
    let (inside, entered) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicU32::new(0)));
    let threads: Vec<_> = (0..THREADS)
        .map(|thread| {
            let (temp, inside, entered) = (temp.clone(), inside.clone(), entered.clone());
            std::thread::spawn(move || -> Test {
                let ring = Scheduler::build(&GkRingBuilder::new().entries(8).lock_retry(Duration::ZERO), ())?;
                let handle: &Handle = &ring;
                block_on(&ring, async {
                    for round in 0..ROUNDS {
                        if (thread + round) % 5 == 0 {
                            // Given up at any moment.
                            let _ = timeout(handle, Duration::from_micros(u64::from(round) * 50), FileLock::lock(handle, &temp.0)).await;
                        }
                        let lock = FileLock::lock(handle, &temp.0).await?;
                        assert!(!inside.swap(true, SeqCst), "two at once");
                        entered.fetch_add(1, SeqCst);
                        lock.file().write_all("x").await.0?;
                        assert!(inside.swap(false, SeqCst));
                        if (thread + round) % 3 == 0 { lock.remove().await? } else { drop(lock) }
                    }
                    Test::Ok(())
                })
            })
        })
        .collect();
    for thread in threads {
        join(thread)??;
    }
    assert_eq!(entered.load(SeqCst), THREADS * ROUNDS);
    Ok(())
}
