//! A file that is locked for as long as it is held.

use std::{
    ffi::CString,
    fs::TryLockError,
    io,
    mem::{self, ManuallyDrop},
    os::{
        fd::{AsRawFd, RawFd},
        unix::ffi::OsStrExt,
    },
    path::{Path, PathBuf},
};

use gatotkaca_iouring_contracts::errors::RingError;
use gatotkaca_iouring_core::{
    fs,
    ring::{Handle, Operation},
};
use gatotkaca_iouring_scheduler::timers::sleep;
use io_uring::{opcode, squeue::Entry, types::Fd};

use super::{File, Metadata, OpenOptions};

/// A file that nobody else has locked, until this is dropped: for a file that says who may write, as a program keeps one beside its data.
///
/// ```
/// # #[path = "../../../gatotkaca-iouring-core/tests/common/mod.rs"] mod common;
/// use gatotkaca_iouring_core::ring::Handle;
/// use gatotkaca_iouring_streams::fs::{File, FileLock};
///
/// async fn alone(ring: &Handle, path: &std::path::Path) -> std::io::Result<()> {
///     // Waits for whoever has it. The file is created if it is not there.
///     let lock = FileLock::lock(ring, path).await?;
///     lock.file().write_all("mine").await.0?;
///     assert!(FileLock::try_lock(ring, path).await.is_err());
///     drop(lock);
///
///     // The same with options of your own.
///     let lock = File::options().write(true).append(true).create(true).mode(0o600).open_locked(ring, path).await?;
///     lock.remove().await
/// }
/// # let ring = gatotkaca_iouring_scheduler::Scheduler::new(8)?;
/// # common::block_on(&ring, alone(&ring, &std::env::temp_dir().join(format!("gatotkaca-streams-lock-doc-{}", std::process::id()))))?;
/// # Ok::<(), std::io::Error>(())
/// ```
///
/// - **It excludes** every other `FileLock`, of this process too, and what other programs lock with `fcntl(2)`, such as SQLite, be it all of the file or a
///   part. It does not see [`File::lock`] and the other methods of that name, which are `flock(2)` as in the standard library: use one kind for a file.
/// - **It is that of the path.** If the file was removed or replaced before the lock was there, it would exclude nobody, and is not handed out.
/// - **It lasts as long as the open file**: until this is dropped, and each [`File`] that was cloned from [`file`](Self::file), and each operation on it has
///   ended. So a write whose future was dropped never reaches the file under the lock of another. Drive the ring to let such a one end.
/// - It is advisory: who does not ask for the lock is not kept out.
#[derive(Debug)]
#[must_use = "the lock is gone when this is dropped"]
pub struct FileLock {
    /// Here until the drop.
    file: ManuallyDrop<File>,
    path: PathBuf,
}

impl FileLock {
    /// Open the file at `path` to read and write it, or create it, and wait for its lock: [`OpenOptions::open_locked`].
    pub async fn lock(ring: &Handle, path: impl AsRef<Path>) -> io::Result<Self> {
        Self::options().open_locked(ring, path).await
    }

    /// The same without waiting: [`OpenOptions::try_open_locked`].
    pub async fn try_lock(ring: &Handle, path: impl AsRef<Path>) -> Result<Self, TryLockError> {
        Self::options().try_open_locked(ring, path).await
    }

    fn options() -> OpenOptions {
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true);
        options
    }

    /// The file. A clone of it keeps the lock.
    pub fn file(&self) -> &File {
        &self.file
    }

    /// Delete the file, and then let go of the lock. Who waits for the lock finds the file gone, and starts over with the path.
    ///
    /// If the future is dropped, the file is deleted or not, and the lock is there until that is decided.
    pub async fn remove(self) -> io::Result<()> {
        let path = CString::new(self.path.as_os_str().as_bytes()).map_err(|_| RingError::InvalidArgument)?;
        let ring = self.file().ring().clone();
        // The operation has the lock, also if the future is dropped: otherwise another could have it, and a new file there, before the kernel comes to
        // delete one.
        ring.start(Remove { path, lock: self }).await
    }
}

impl Drop for FileLock {
    fn drop(&mut self) {
        // SAFETY: it is not used again.
        let file = unsafe { ManuallyDrop::take(&mut self.file) };
        // With another handle, or something in flight, it is the last of them that closes the file, and the lock goes with it.
        if let Ok(file) = file.into_std() {
            // The close does that too, unless a program that is just being started has a copy of the descriptor: so nothing to do about an error.
            let _ = set_lock(file.as_raw_fd(), libc::F_UNLCK);
        }
    }
}

/// Opening a file that is to be locked.
impl OpenOptions {
    /// Open the file at `path` with these options and wait for its lock, which is that of a [`FileLock`]. It needs `write` or `append`.
    ///
    /// It is tried every [`lock_retry`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.lock_retry), without blocking the thread. For a limit
    /// of time use `timeout`: dropping the future gives up. `truncate` is refused with `InvalidInput`, as it would empty a file that another has
    /// locked: use [`File::set_len`] once the lock is there.
    pub async fn open_locked(&self, ring: &Handle, path: impl AsRef<Path>) -> io::Result<FileLock> {
        loop {
            match self.try_open_locked(ring, &path).await {
                Ok(lock) => return Ok(lock),
                Err(TryLockError::WouldBlock) => sleep(ring, ring.settings().lock_retry).await?,
                Err(TryLockError::Error(error)) => return Err(error),
            }
        }
    }

    /// The same without waiting. If another has the lock, or had it and has just removed or replaced the file, that is
    /// [`TryLockError::WouldBlock`].
    pub async fn try_open_locked(&self, ring: &Handle, path: impl AsRef<Path>) -> Result<FileLock, TryLockError> {
        if self.truncates() {
            return Err(TryLockError::Error(RingError::InvalidArgument.into()));
        }
        let path = path.as_ref();
        let file = self.open(ring, path).await.map_err(TryLockError::Error)?;
        if !set_lock(file.as_raw_fd(), libc::F_WRLCK).map_err(TryLockError::Error)? {
            return Err(TryLockError::WouldBlock);
        }
        let lock = FileLock { file: ManuallyDrop::new(file), path: path.to_owned() };
        // A lock is that of a file, not of a name: who had it before can have deleted the file after it was opened here, and the next would lock a
        // new one of the same name.
        let ours = lock.file().metadata().await.map_err(TryLockError::Error)?;
        match fs::statx_path(ring, path, 0).await.map(Metadata::new) {
            Ok(there) if (there.dev(), there.ino()) == (ours.dev(), ours.ino()) => Ok(lock),
            Ok(_) => Err(TryLockError::WouldBlock),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Err(TryLockError::WouldBlock),
            Err(error) => Err(TryLockError::Error(error)),
        }
    }
}

/// Lock all of an open file (`F_WRLCK`) or let go of it (`F_UNLCK`), without waiting. False if another has locked any part of it.
///
/// The lock is one of the open file (`F_OFD_SETLK`) and not of the process (`F_SETLK`). The two exclude each other, but that of a process is
/// granted to the process a second time, and is gone as soon as it closes any descriptor of the file.
fn set_lock(fd: RawFd, kind: libc::c_int) -> io::Result<bool> {
    // SAFETY: integers only, for which zero is a value: from the first byte on, without an end, and no process, as this kind of lock wants it.
    let mut region: libc::flock64 = unsafe { mem::zeroed() };
    region.l_type = kind as libc::c_short;
    region.l_whence = libc::SEEK_SET as libc::c_short;
    // SAFETY: a plain call, which reads the region.
    if unsafe { libc::fcntl(fd, libc::F_OFD_SETLK, &raw const region) } != -1 {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    match error.raw_os_error() {
        Some(libc::EAGAIN | libc::EACCES) => Ok(false),
        _ => Err(error),
    }
}

/// Deletes the file at `path`, and has its lock until that is done.
struct Remove {
    path: CString,
    lock: FileLock,
}

// SAFETY: the bytes of a `CString` are on the heap.
unsafe impl Operation for Remove {
    type Output = io::Result<()>;

    fn entry(&mut self) -> Entry {
        opcode::UnlinkAt::new(Fd(libc::AT_FDCWD), self.path.as_ptr()).build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<()> {
        result.map(drop)
    }

    /// The kernel may still read the path, and delete the file: both are kept for good, and the lock with them.
    fn lost(self) -> Result<Self::Output, Self> {
        mem::forget((self.path, self.lock));
        Ok(Err(RingError::Closed.into()))
    }
}
