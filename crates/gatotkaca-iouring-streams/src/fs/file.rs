//! The file and its methods.

use std::{
    fmt,
    fs::{FileTimes, Permissions, TryLockError},
    io::{self, Seek as _, SeekFrom},
    mem::ManuallyDrop,
    os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, RawFd},
    path::Path,
    time::SystemTime,
};

use gatotkaca_iouring_contracts::{
    buf::{BufResult, IoBuf, IoBufMut},
    errors::RingError,
    target::{AsTarget, Target},
};
use gatotkaca_iouring_core::{
    fs,
    ring::{Close, Handle, Op, Operation, SharedFd},
};
use gatotkaca_iouring_scheduler::timers::sleep;

use super::{Metadata, OpenOptions};
use crate::whole::{drain, fill};

/// An open file, as [`std::fs::File`]: see the [module](super) for what is different.
#[derive(Clone)]
pub struct File {
    ring: Handle,
    fd: SharedFd,
}

/// Methods that are those of the standard library, called at once.
macro_rules! as_std {
    ($($name:ident($($arg:ident: $ty:ty),*) -> $result:ty;)*) => {$(
        #[doc = concat!("The method [`", stringify!($name), "`](std::fs::File::", stringify!($name), ") of the standard library, called at once.")]
        pub fn $name(&self, $($arg: $ty),*) -> $result {
            self.std().$name($($arg),*)
        }
    )*};
}

/// How a file is made and let go.
impl File {
    pub(super) fn new(ring: &Handle, fd: SharedFd) -> Self {
        Self { ring: ring.clone(), fd }
    }

    /// Open a file to read it.
    pub async fn open(ring: &Handle, path: impl AsRef<Path>) -> io::Result<Self> {
        OpenOptions::new().read(true).open(ring, path).await
    }

    /// Open a file to write it. It is created if it is not there, and emptied if it is.
    pub async fn create(ring: &Handle, path: impl AsRef<Path>) -> io::Result<Self> {
        OpenOptions::new().write(true).create(true).truncate(true).open(ring, path).await
    }

    /// Create a file to read and write it, and fail with `AlreadyExists` if something is there.
    pub async fn create_new(ring: &Handle, path: impl AsRef<Path>) -> io::Result<Self> {
        OpenOptions::new().read(true).write(true).create_new(true).open(ring, path).await
    }

    /// The options to open one with, of which none is set.
    pub fn options() -> OpenOptions {
        OpenOptions::new()
    }

    /// Take over a file of the standard library, and through that any other descriptor.
    pub fn from_std(ring: &Handle, file: std::fs::File) -> Self {
        Self::new(ring, SharedFd::new(file))
    }

    /// The file of the standard library, or this handle again if it is not the only one: another holder, or an operation in flight, still
    /// needs it.
    pub fn into_std(self) -> Result<std::fs::File, Self> {
        let Self { ring, fd } = self;
        fd.try_into_owned().map(std::fs::File::from).map_err(|fd| Self { ring, fd })
    }

    /// Close the file through the ring, and tell of an error, such as one of an earlier write on a network. This handle comes back if it is not the
    /// only one, as for [`into_std`](Self::into_std). The close happens also if the future is dropped.
    pub fn close(self) -> Result<Op<Close>, Self> {
        let Self { ring, fd } = self;
        fd.close(&ring).map_err(|fd| Self { ring, fd })
    }

    /// Another file descriptor for the same open file, as in the standard library: they share the position and the locks. For another handle
    /// [`Clone`] is enough, and costs no system call.
    pub fn try_clone(&self) -> io::Result<Self> {
        Ok(Self::from_std(&self.ring, self.std().try_clone()?))
    }

    pub(super) fn ring(&self) -> &Handle {
        &self.ring
    }

    /// The file as the standard library has it, for a call of it.
    fn std(&self) -> ManuallyDrop<std::fs::File> {
        // SAFETY: the descriptor is open, and stays so for the call: `self` holds it. What is made here never closes it.
        ManuallyDrop::new(unsafe { std::fs::File::from_raw_fd(self.fd.as_raw_fd()) })
    }
}

/// At the position of the file, which moves on. For one call at a time: see the [module](super).
impl File {
    /// Read what is at the position, as `Read::read`. Returns how many bytes that was, 0 at the end. A buffer without room gives 0 too.
    pub async fn read<B: IoBufMut<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
        fs::read(&self.ring, &self.fd, buf).await
    }

    /// As [`read`](Self::read) into several buffers, each after the one before is full, as `Read::read_vectored`. Those that nothing came for
    /// are empty then.
    pub async fn read_vectored<B: IoBufMut<By>, By: 'static>(&self, bufs: Vec<B>) -> BufResult<usize, Vec<B>> {
        fs::read_vectored(&self.ring, &self.fd, bufs).await
    }

    /// Fill the whole room of `buf`, as `Read::read_exact`. If the file ends before, that is the error `UnexpectedEof`. What came before an
    /// error is in the buffer.
    ///
    /// A `Vec` or `BytesMut` can have more room than it was asked for: say how much with `buf.into_slice_mut(..n)`.
    pub async fn read_exact<B: IoBufMut<By> + IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<(), B> {
        fill(buf, async |part, _| self.read(part).await).await
    }

    /// Append all that is there until the end of the file, as `Read::read_to_end`. Returns how much that was. What came before an error is in the
    /// buffer.
    ///
    /// Each read asks for no more than a [`file_chunk`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.file_chunk), so that other tasks
    /// have their turn. A full buffer gets room for that much to begin with: for many short files hand in one with the room they need.
    pub async fn read_to_end(&self, mut buf: Vec<u8>) -> BufResult<usize, Vec<u8>> {
        let before = buf.len();
        let chunk = self.ring.settings().file_chunk.max(1) as usize;
        let mut grown = 0;
        loop {
            if buf.len() == buf.capacity() {
                // How much is left is only asked once a first chunk was not enough: a worker of the kernel has to answer, which takes longer than
                // all of a short file. One byte more than that is for the read that finds the end.
                let left = if grown == 1 { self.left().await } else { 0 };
                let more = if left == 0 { chunk } else { left.saturating_add(1) };
                grown += 1;
                if let Err(error) = buf.try_reserve(more) {
                    return (Err(error.into()), buf);
                }
            }
            let (start, end) = (buf.len(), buf.capacity().min(buf.len().saturating_add(chunk)));
            let part = match buf.into_slice_mut(start..end) {
                Ok(part) => part,
                Err(error) => return (Err(RingError::InvalidArgument.into()), error.into_inner()),
            };
            let (result, part) = self.read(part).await;
            buf = part.into_inner();
            match result {
                Ok(0) => return (Ok(buf.len() - before), buf),
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return (Err(error), buf),
            }
        }
    }

    /// As [`read_to_end`](Self::read_to_end) for text, as `Read::read_to_string`. If it is not UTF-8, that is the error `InvalidData`, and `text` is as
    /// it was, although the position has moved.
    pub async fn read_to_string(&self, text: String) -> BufResult<usize, String> {
        let before = text.len();
        let (mut result, mut bytes) = self.read_to_end(text.into_bytes()).await;
        if std::str::from_utf8(&bytes[before..]).is_err() {
            bytes.truncate(before);
            // An error of the file tells more.
            result = result.and_then(|_| Err(no_text()));
        }
        // SAFETY: what was there is a `String`, and what is behind it was looked at, or is gone.
        (result, unsafe { String::from_utf8_unchecked(bytes) })
    }

    /// Write the bytes of `buf`, as `Write::write`. Returns how many were taken, which can be fewer than there are.
    pub async fn write<B: IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
        fs::write(&self.ring, &self.fd, buf).await
    }

    /// As [`write`](Self::write), from several buffers one after the other, as `Write::write_vectored`.
    pub async fn write_vectored<B: IoBuf<By>, By: 'static>(&self, bufs: Vec<B>) -> BufResult<usize, Vec<B>> {
        fs::write_vectored(&self.ring, &self.fd, bufs).await
    }

    /// Write all bytes of `buf`, as `Write::write_all`. After an error nothing tells how many were taken.
    pub async fn write_all<B: IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<(), B> {
        drain(buf, async |part, _| self.write(part).await).await
    }

    /// Move the position, as `Seek::seek`, and return it. Called at once: nothing waits for the disk.
    pub fn seek(&self, to: SeekFrom) -> io::Result<u64> {
        self.std().seek(to)
    }

    /// Move the position by `offset`, as `Seek::seek_relative`.
    pub fn seek_relative(&self, offset: i64) -> io::Result<()> {
        self.std().seek_relative(offset)
    }

    /// Move the position to the start, as `Seek::rewind`.
    pub fn rewind(&self) -> io::Result<()> {
        self.std().rewind()
    }

    /// Where the position is, as `Seek::stream_position`.
    pub fn stream_position(&self) -> io::Result<u64> {
        self.std().stream_position()
    }

    /// How many bytes are behind the position, as far as that is known: 0 for a pipe, and for a file of `/proc`.
    async fn left(&self) -> usize {
        let (Ok(position), Ok(metadata)) = (self.stream_position(), self.metadata().await) else { return 0 };
        // UNWRAP: does not panic. More than there are addresses is refused as too much memory.
        usize::try_from(metadata.len().saturating_sub(position)).unwrap_or(usize::MAX)
    }
}

/// At an offset, as [`FileExt`](std::os::unix::fs::FileExt). The position is not used, so that any number of these can be under way at once. An
/// offset past `i64::MAX` is refused with `InvalidInput`.
impl File {
    /// Read what is at `offset`. Returns how many bytes that was, 0 at the end.
    pub async fn read_at<B: IoBufMut<By>, By: 'static>(&self, buf: B, offset: u64) -> BufResult<usize, B> {
        fs::read_at(&self.ring, &self.fd, buf, offset).await
    }

    /// As [`read_exact`](Self::read_exact), from `offset` on.
    pub async fn read_exact_at<B: IoBufMut<By> + IoBuf<By>, By: 'static>(&self, buf: B, offset: u64) -> BufResult<(), B> {
        fill(buf, async |part, done| self.read_at(part, offset + done as u64).await).await
    }

    /// Write the bytes of `buf` at `offset`. Returns how many were taken. If the file was opened with `append`, they go to its end all the same, as
    /// Linux does it.
    pub async fn write_at<B: IoBuf<By>, By: 'static>(&self, buf: B, offset: u64) -> BufResult<usize, B> {
        fs::write_at(&self.ring, &self.fd, buf, offset).await
    }

    /// As [`write_all`](Self::write_all), from `offset` on.
    pub async fn write_all_at<B: IoBuf<By>, By: 'static>(&self, buf: B, offset: u64) -> BufResult<(), B> {
        drain(buf, async |part, done| self.write_at(part, offset + done as u64).await).await
    }
}

/// About the file as a whole.
impl File {
    /// Bring the content and the metadata to the disk, as [`std::fs::File::sync_all`]. It covers the writes that have ended.
    pub async fn sync_all(&self) -> io::Result<()> {
        uninterrupted(|| fs::fsync(&self.ring, &self.fd)).await
    }

    /// As [`sync_all`](Self::sync_all), without the metadata that is not needed to read the content.
    pub async fn sync_data(&self) -> io::Result<()> {
        uninterrupted(|| fs::fdatasync(&self.ring, &self.fd)).await
    }

    /// Make the file `size` bytes long, as [`std::fs::File::set_len`]: what is behind that is gone, and what is missing reads as zeros. The position
    /// stays.
    pub async fn set_len(&self, size: u64) -> io::Result<()> {
        uninterrupted(|| fs::ftruncate(&self.ring, &self.fd, size)).await
    }

    /// What the kernel knows about the file.
    pub async fn metadata(&self) -> io::Result<Metadata> {
        fs::statx(&self.ring, &self.fd).await.map(Metadata::new)
    }

    /// Wait for the lock that only one can have, as [`std::fs::File::lock`]. It is that of the open file, so that handles and `try_clone`s share it, and
    /// is gone with the last of them.
    ///
    /// It is `flock(2)`, which programs that lock with `fcntl(2)` do not see: for those, and for a guard, there is [`FileLock`](super::FileLock).
    ///
    /// It is tried every [`lock_retry`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.lock_retry). For a limit of time use `timeout`:
    /// dropping the future leaves no lock behind.
    pub async fn lock(&self) -> io::Result<()> {
        self.locked(std::fs::File::try_lock).await
    }

    /// The same for a lock that several can have, as [`std::fs::File::lock_shared`].
    pub async fn lock_shared(&self) -> io::Result<()> {
        self.locked(std::fs::File::try_lock_shared).await
    }

    async fn locked(&self, take: fn(&std::fs::File) -> Result<(), TryLockError>) -> io::Result<()> {
        // Also with zero the task with the lock has its turn: a timer waits for the next tick at least.
        let pause = self.ring.settings().lock_retry;
        loop {
            match take(&self.std()) {
                Ok(()) => return Ok(()),
                Err(TryLockError::WouldBlock) => sleep(&self.ring, pause).await?,
                Err(TryLockError::Error(error)) => return Err(error),
            }
        }
    }

    as_std! {
        try_lock() -> Result<(), TryLockError>;
        try_lock_shared() -> Result<(), TryLockError>;
        unlock() -> io::Result<()>;
        set_permissions(permissions: Permissions) -> io::Result<()>;
        set_times(times: FileTimes) -> io::Result<()>;
        set_modified(time: SystemTime) -> io::Result<()>;
    }
}

/// Run an operation again for as long as a signal ends it, where the standard library does so.
pub(super) async fn uninterrupted<O: Operation<Output = io::Result<T>>, T>(mut start: impl FnMut() -> Op<O>) -> io::Result<T> {
    loop {
        match start().await {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            result => return result,
        }
    }
}

/// The error of the standard library for what is not UTF-8, which only it can make without the heap. The other arm is never reached.
fn no_text() -> io::Error {
    match io::Read::read_to_string(&mut &[0xff][..], &mut String::new()) {
        Err(error) => error,
        Ok(_) => RingError::InvalidArgument.into(),
    }
}

// SAFETY: the value holds the open file, which nothing here replaces.
unsafe impl AsTarget for File {
    fn target(&self) -> Target {
        self.fd.target()
    }
}

impl AsFd for File {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

impl AsRawFd for File {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

impl fmt::Debug for File {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.std().fmt(f)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        pin::pin,
        task::{Context, Poll, Waker},
    };

    use gatotkaca_iouring_scheduler::Scheduler;
    use io_uring::{opcode, squeue::Entry};

    use super::*;

    /// One that only tells what it was refused for.
    struct Refused;

    // SAFETY: no pointer and no file.
    unsafe impl Operation for Refused {
        type Output = io::Result<()>;

        fn entry(&mut self) -> Entry {
            opcode::Nop::new().build()
        }

        fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<()> {
            result.map(drop)
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "io_uring is a system call miri does not know")]
    fn what_a_signal_ended_is_done_again_and_another_error_is_told() -> io::Result<()> {
        let ring = Scheduler::new(2)?;
        let mut errors = [libc::EINTR, libc::EINTR, libc::EACCES, libc::EINTR].into_iter();
        let mut next = || ring.reject(Refused, errors.next().map_or_else(|| RingError::Closed.into(), io::Error::from_raw_os_error));
        let told = pin!(uninterrupted(&mut next)).poll(&mut Context::from_waker(Waker::noop()));
        assert!(matches!(told, Poll::Ready(Err(error)) if error.raw_os_error() == Some(libc::EACCES)));
        assert_eq!(errors.next(), Some(libc::EINTR), "and then no more");
        Ok(())
    }
}
