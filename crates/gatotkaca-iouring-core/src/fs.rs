//! Operations on files. Each function starts one and returns its future.
//!
//! They are ordinary [`Operation`]s: this module uses nothing of the ring that another crate could not.

use std::{
    ffi::CString,
    io,
    marker::PhantomData,
    os::{fd::AsRawFd, unix::ffi::OsStrExt},
    path::Path,
};

use gatotkaca_iouring_contracts::{
    buf::{BufResult, IoBuf, IoBufMut},
    errors::RingError,
    target::AsTarget,
};
use io_uring::{
    opcode,
    squeue::Entry,
    types::{Fd, FsyncFlags},
};

use crate::{
    entry::{entry_len, pieces_to_fill, pieces_to_send, received_in_pieces, with_safety},
    ring::{Handle, Op, Operation, SharedFd, opened},
    with_target,
};

/// The offset that stands for the file's own position, as `read(2)` and `write(2)` use it.
const FILE_POSITION: u64 = u64::MAX;

/// Offsets are signed in the kernel, and -1 means something else.
fn check_offset(offset: u64) -> io::Result<()> {
    if i64::try_from(offset).is_err() { Err(RingError::InvalidArgument.into()) } else { Ok(()) }
}

fn c_path(path: &Path) -> io::Result<CString> {
    CString::new(path.as_os_str().as_bytes()).map_err(|_| RingError::InvalidArgument.into())
}

/// Start `operation`, unless `checked` is an error already.
fn start<O: Operation>(ring: &Handle, checked: io::Result<()>, operation: O) -> Op<O> {
    match checked {
        Ok(()) => ring.start(operation),
        Err(error) => ring.reject(operation, error),
    }
}

/// The operation of [`read`] and [`read_at`].
pub struct Read<F, B, By = ()> {
    file: F,
    buf: B,
    offset: u64,
    /// Whose implementation of the buffer trait is used.
    by: PhantomData<fn() -> By>,
}

/// Read at `offset`, from the start of `buf` and up to its room. The file's own position is not used.
///
/// Returns how many bytes were read, 0 at the end of the file. Then `buf` holds exactly those. An `offset` past `i64::MAX` is refused
/// with `InvalidInput`.
pub fn read_at<F: AsTarget + Clone, B: IoBufMut<By>, By: 'static>(ring: &Handle, file: &F, buf: B, offset: u64) -> Op<Read<F, B, By>> {
    start(ring, check_offset(offset), Read { file: file.clone(), buf, offset, by: PhantomData })
}

/// Like [`read_at`], but at the file's own position, which moves on. Also for what has no position, such as a pipe.
///
/// Several of these at once on one file have no order among them.
pub fn read<F: AsTarget + Clone, B: IoBufMut<By>, By: 'static>(ring: &Handle, file: &F, buf: B) -> Op<Read<F, B, By>> {
    ring.start(Read { file: file.clone(), buf, offset: FILE_POSITION, by: PhantomData })
}

// SAFETY: `IoBufMut` promises that the memory stays in place while the value lives; the value holds the file.
unsafe impl<F: AsTarget, B: IoBufMut<By>, By: 'static> Operation for Read<F, B, By> {
    type Output = BufResult<usize, B>;

    fn entry(&mut self) -> Entry {
        let (ptr, len) = (self.buf.write_ptr(), entry_len(self.buf.bytes_total()));
        with_target!(self.file.target(), |fd| opcode::Read::new(fd, ptr, len).offset(self.offset).build())
    }

    fn complete(mut self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        let result = result.map(|n| n as usize);
        if let Ok(n) = result {
            // SAFETY: the kernel wrote `n` bytes, no more than it was given room for.
            unsafe { self.buf.set_init(n) };
        }
        (result, self.buf)
    }
}

/// The operation of [`write()`] and [`write_at`].
pub struct Write<F, B, By = ()> {
    file: F,
    buf: B,
    offset: u64,
    /// Whose implementation of the buffer trait is used.
    by: PhantomData<fn() -> By>,
}

/// Write the initialized bytes of `buf` at `offset`. The file's own position is not used.
///
/// Returns how many bytes were written, which can be fewer than there are. An `offset` past `i64::MAX` is refused with
/// `InvalidInput`.
pub fn write_at<F: AsTarget + Clone, B: IoBuf<By>, By: 'static>(ring: &Handle, file: &F, buf: B, offset: u64) -> Op<Write<F, B, By>> {
    start(ring, check_offset(offset), Write { file: file.clone(), buf, offset, by: PhantomData })
}

/// Like [`write_at`], but at the file's own position, which moves on. Also for what has no position, such as a pipe.
///
/// Several of these at once on one file have no order among them.
pub fn write<F: AsTarget + Clone, B: IoBuf<By>, By: 'static>(ring: &Handle, file: &F, buf: B) -> Op<Write<F, B, By>> {
    ring.start(Write { file: file.clone(), buf, offset: FILE_POSITION, by: PhantomData })
}

// SAFETY: `IoBuf` promises that the memory stays in place while the value lives; the value holds the file.
unsafe impl<F: AsTarget, B: IoBuf<By>, By: 'static> Operation for Write<F, B, By> {
    type Output = BufResult<usize, B>;

    fn entry(&mut self) -> Entry {
        let (ptr, len) = (self.buf.read_ptr(), entry_len(self.buf.bytes_init()));
        with_target!(self.file.target(), |fd| opcode::Write::new(fd, ptr, len).offset(self.offset).build())
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        (result.map(|n| n as usize), self.buf)
    }
}

/// The operation of [`read_vectored`].
pub struct ReadVectored<F, B, By = ()> {
    file: F,
    bufs: Vec<B>,
    pieces: Vec<libc::iovec>,
    /// Whose implementation of the buffer trait is used.
    by: PhantomData<fn() -> By>,
}

/// As [`read()`], into several buffers, one after the other: the next is used once one is full. Those that nothing came for are empty then.
/// Only the first 1024 are used.
pub fn read_vectored<F: AsTarget + Clone, B: IoBufMut<By>, By: 'static>(
    ring: &Handle,
    file: &F,
    bufs: Vec<B>,
) -> Op<ReadVectored<F, B, By>> {
    ring.start(ReadVectored { file: file.clone(), bufs, pieces: Vec::new(), by: PhantomData })
}

// SAFETY: as for `Read`; the pieces are on the heap.
unsafe impl<F: AsTarget, B: IoBufMut<By>, By: 'static> Operation for ReadVectored<F, B, By> {
    type Output = BufResult<usize, Vec<B>>;

    fn entry(&mut self) -> Entry {
        self.pieces = pieces_to_fill(&mut self.bufs);
        let (ptr, len) = (self.pieces.as_ptr(), entry_len(self.pieces.len()));
        with_target!(self.file.target(), |fd| opcode::Readv::new(fd, ptr, len).offset(FILE_POSITION).build())
    }

    fn complete(mut self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        let result = result.map(|n| n as usize);
        if let Ok(n) = result {
            // SAFETY: the kernel wrote `n` bytes, one piece after the other.
            unsafe { received_in_pieces(&mut self.bufs, n) };
        }
        (result, self.bufs)
    }
}

/// The operation of [`write_vectored`].
pub struct WriteVectored<F, B, By = ()> {
    file: F,
    bufs: Vec<B>,
    pieces: Vec<libc::iovec>,
    /// Whose implementation of the buffer trait is used.
    by: PhantomData<fn() -> By>,
}

/// As [`write()`], from several buffers, one after the other. Only the first 1024 are used.
pub fn write_vectored<F: AsTarget + Clone, B: IoBuf<By>, By: 'static>(
    ring: &Handle,
    file: &F,
    bufs: Vec<B>,
) -> Op<WriteVectored<F, B, By>> {
    ring.start(WriteVectored { file: file.clone(), bufs, pieces: Vec::new(), by: PhantomData })
}

// SAFETY: as for `Write`; the pieces are on the heap.
unsafe impl<F: AsTarget, B: IoBuf<By>, By: 'static> Operation for WriteVectored<F, B, By> {
    type Output = BufResult<usize, Vec<B>>;

    fn entry(&mut self) -> Entry {
        self.pieces = pieces_to_send(&self.bufs);
        let (ptr, len) = (self.pieces.as_ptr(), entry_len(self.pieces.len()));
        with_target!(self.file.target(), |fd| opcode::Writev::new(fd, ptr, len).offset(FILE_POSITION).build())
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        (result.map(|n| n as usize), self.bufs)
    }
}

/// How to open a file. The same options and rules as [`std::fs::OpenOptions`]. Refused with `InvalidInput`:
/// - none of `read`, `write` and `append`;
/// - `truncate`, `create` or `create_new` without `write` or `append`;
/// - `append` with `truncate`, unless `create_new` is set.
#[derive(Clone, Debug)]
pub struct OpenOptions {
    read: bool,
    write: bool,
    append: bool,
    truncate: bool,
    create: bool,
    create_new: bool,
    mode: u32,
    custom_flags: i32,
}

impl Default for OpenOptions {
    fn default() -> Self {
        Self::new()
    }
}

macro_rules! options {
    ($($(#[$doc:meta])* $name:ident: $ty:ty),* $(,)?) => {$(
        $(#[$doc])*
        pub fn $name(mut self, $name: $ty) -> Self {
            self.$name = $name;
            self
        }
    )*};
}

impl OpenOptions {
    /// Nothing set: choose at least one of read, write and append.
    pub fn new() -> Self {
        Self { read: false, write: false, append: false, truncate: false, create: false, create_new: false, mode: 0o666, custom_flags: 0 }
    }

    options! {
        /// Allow reads.
        read: bool,
        /// Allow writes.
        write: bool,
        /// Allow writes, all of them at the end.
        append: bool,
        /// Empty the file. Needs `write`.
        truncate: bool,
        /// Create the file if it is not there. Needs `write` or `append`.
        create: bool,
        /// Create the file, and fail if something is there.
        create_new: bool,
        /// The permissions of a file that is created, less the process's umask. 0o666 unless set.
        mode: u32,
        /// More `O_*` flags. The access mode in them is ignored.
        custom_flags: i32,
    }

    fn flags(&self, close_on_exec: bool) -> io::Result<i32> {
        let access = match (self.read, self.write, self.append) {
            (true, false, false) => libc::O_RDONLY,
            (false, true, false) => libc::O_WRONLY,
            (true, true, false) => libc::O_RDWR,
            (false, _, true) => libc::O_WRONLY | libc::O_APPEND,
            (true, _, true) => libc::O_RDWR | libc::O_APPEND,
            (false, false, false) => return Err(RingError::InvalidArgument.into()),
        };
        if !self.write && !self.append && (self.truncate || self.create || self.create_new) {
            return Err(RingError::InvalidArgument.into());
        }
        if self.append && self.truncate && !self.create_new {
            return Err(RingError::InvalidArgument.into());
        }
        let creation = match (self.create, self.truncate, self.create_new) {
            (_, _, true) => libc::O_CREAT | libc::O_EXCL,
            (true, true, false) => libc::O_CREAT | libc::O_TRUNC,
            (true, false, false) => libc::O_CREAT,
            (false, true, false) => libc::O_TRUNC,
            (false, false, false) => 0,
        };
        let flags = access | creation | self.custom_flags & !libc::O_ACCMODE;
        Ok(with_safety(flags, libc::O_CLOEXEC, close_on_exec))
    }
}

/// The operation of [`open`].
#[derive(Debug)]
pub struct Open {
    path: CString,
    flags: i32,
    mode: u32,
}

/// Open the file at `path`, relative to the working directory. It is closed on `exec` (`O_CLOEXEC`),
/// unless the setting [`open_close_on_exec`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.open_close_on_exec) is off.
pub fn open(ring: &Handle, path: impl AsRef<Path>, options: &OpenOptions) -> Op<Open> {
    match (c_path(path.as_ref()), options.flags(ring.settings().open_close_on_exec)) {
        (Ok(path), Ok(flags)) => ring.start(Open { path, flags, mode: options.mode }),
        (Err(error), _) | (_, Err(error)) => ring.reject(Open { path: CString::default(), flags: 0, mode: 0 }, error),
    }
}

// SAFETY: the bytes of a `CString` are on the heap.
unsafe impl Operation for Open {
    type Output = io::Result<SharedFd>;

    fn entry(&mut self) -> Entry {
        opcode::OpenAt::new(Fd(libc::AT_FDCWD), self.path.as_ptr()).flags(self.flags).mode(self.mode).build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<SharedFd> {
        // SAFETY: the result of an open is a new descriptor.
        result.map(|fd| unsafe { opened(fd) })
    }

    fn discard(self, result: io::Result<u32>, flags: u32) {
        drop(self.complete(result, flags));
    }

    /// The kernel may still read the path: it is leaked. A file that it opens all the same stays open, as nobody hears its number.
    fn lost(self) -> Result<Self::Output, Self> {
        std::mem::forget(self.path);
        Ok(Err(RingError::Closed.into()))
    }
}

/// The operation of [`fsync`] and [`fdatasync`].
#[derive(Debug)]
pub struct Fsync<F> {
    file: F,
    flags: FsyncFlags,
}

/// Bring the file's data and metadata to the disk, like `fsync(2)`.
///
/// It covers what was written before: wait for a write to complete first. It has no order with writes in flight.
pub fn fsync<F: AsTarget + Clone>(ring: &Handle, file: &F) -> Op<Fsync<F>> {
    ring.start(Fsync { file: file.clone(), flags: FsyncFlags::empty() })
}

/// Like [`fsync`], without metadata that is not needed to read the data, like `fdatasync(2)`.
pub fn fdatasync<F: AsTarget + Clone>(ring: &Handle, file: &F) -> Op<Fsync<F>> {
    ring.start(Fsync { file: file.clone(), flags: FsyncFlags::DATASYNC })
}

// SAFETY: no pointers; the value holds the file.
unsafe impl<F: AsTarget> Operation for Fsync<F> {
    type Output = io::Result<()>;

    fn entry(&mut self) -> Entry {
        with_target!(self.file.target(), |fd| opcode::Fsync::new(fd).flags(self.flags).build())
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<()> {
        result.map(drop)
    }

    /// Nothing is pointed to. Whether the data reached the disk is not known.
    fn lost(self) -> Result<Self::Output, Self> {
        Ok(Err(RingError::Closed.into()))
    }
}

/// The operation of [`ftruncate`].
#[derive(Debug)]
pub struct Ftruncate<F> {
    file: F,
    len: u64,
}

/// Make the file `len` bytes long, like `ftruncate(2)`: what is behind that is gone, and what is missing reads as zeros. The file's own position
/// stays. A `len` past `i64::MAX` is refused with `InvalidInput`.
pub fn ftruncate<F: AsTarget + Clone>(ring: &Handle, file: &F, len: u64) -> Op<Ftruncate<F>> {
    start(ring, check_offset(len), Ftruncate { file: file.clone(), len })
}

// SAFETY: no pointers; the value holds the file.
unsafe impl<F: AsTarget> Operation for Ftruncate<F> {
    type Output = io::Result<()>;

    fn entry(&mut self) -> Entry {
        with_target!(self.file.target(), |fd| opcode::Ftruncate::new(fd, self.len).build())
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<()> {
        result.map(drop)
    }

    /// Nothing is pointed to. Whether the file has the new length is not known.
    fn lost(self) -> Result<Self::Output, Self> {
        Ok(Err(RingError::Closed.into()))
    }
}

/// The operation of [`statx`] and [`statx_path`].
pub struct Statx {
    subject: Subject,
    flags: i32,
    answer: Box<libc::statx>,
}

/// What a [`Statx`] asks about.
enum Subject {
    File(SharedFd),
    Path(CString),
}

impl Statx {
    fn new(subject: Subject, flags: i32) -> Self {
        // SAFETY: `statx` is made of integers only, for which zero is a value.
        let answer = Box::new(unsafe { std::mem::zeroed() });
        Self { subject, flags, answer }
    }
}

/// What the kernel knows about an open file, like `statx(2)` with `STATX_ALL`.
///
/// The field `stx_mask` tells which fields are filled. It takes a [`SharedFd`]: the kernel does not do this for registered
/// files.
pub fn statx(ring: &Handle, file: &SharedFd) -> Op<Statx> {
    ring.start(Statx::new(Subject::File(file.clone()), libc::AT_EMPTY_PATH))
}

/// Like [`statx`], for the file at `path`, relative to the working directory. `flags` are `AT_*` flags: 0, or
/// `AT_SYMLINK_NOFOLLOW` to ask about a symbolic link itself.
pub fn statx_path(ring: &Handle, path: impl AsRef<Path>, flags: i32) -> Op<Statx> {
    match c_path(path.as_ref()) {
        Ok(path) => ring.start(Statx::new(Subject::Path(path), flags)),
        Err(error) => ring.reject(Statx::new(Subject::Path(CString::default()), 0), error),
    }
}

// SAFETY: the path is on the heap or static, the answer on the heap; the value holds the file.
unsafe impl Operation for Statx {
    type Output = io::Result<libc::statx>;

    fn entry(&mut self) -> Entry {
        let (directory, path) = match &self.subject {
            Subject::File(file) => (file.as_raw_fd(), c"".as_ptr()),
            Subject::Path(path) => (libc::AT_FDCWD, path.as_ptr()),
        };
        let answer: *mut libc::statx = &mut *self.answer;
        opcode::Statx::new(Fd(directory), path, answer.cast()).flags(self.flags).mask(libc::STATX_ALL).build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<libc::statx> {
        result.map(|_| *self.answer)
    }

    /// The kernel may still read the path and write the answer: both are leaked.
    fn lost(self) -> Result<Self::Output, Self> {
        Box::leak(self.answer);
        if let Subject::Path(path) = self.subject {
            std::mem::forget(path);
        }
        Ok(Err(RingError::Closed.into()))
    }
}
