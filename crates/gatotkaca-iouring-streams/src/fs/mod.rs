//! The file of the standard library, on the ring: the same names, methods, results and errors as [`std::fs::File`], and what can wait is `async`.
//!
//! ```
//! # #[path = "../../../gatotkaca-iouring-core/tests/common/mod.rs"] mod common;
//! use std::io::SeekFrom;
//! use gatotkaca_iouring_core::ring::Handle;
//! use gatotkaca_iouring_streams::fs::File;
//!
//! async fn notes(ring: &Handle, path: &std::path::Path) -> std::io::Result<String> {
//!     let file = File::options().read(true).write(true).create(true).truncate(true).open(ring, path).await?;
//!     file.write_all("one, two, three").await.0?;
//!     file.sync_all().await?;
//!     assert_eq!(file.metadata().await?.len(), 15);
//!
//!     file.seek(SeekFrom::Start(5))?;
//!     let (result, rest) = file.read_to_string(String::new()).await;
//!     result?;
//!     Ok(rest)
//! }
//! # let ring = gatotkaca_iouring_scheduler::Scheduler::new(8)?;
//! # let path = std::env::temp_dir().join(format!("gatotkaca-iouring-streams-doc-{}", std::process::id()));
//! # let rest = common::block_on(&ring, notes(&ring, &path));
//! # std::fs::remove_file(&path)?;
//! # assert_eq!(rest?, "two, three");
//! # Ok::<(), std::io::Error>(())
//! ```
//!
//! | | Methods |
//! |---|---|
//! | make one | [`open`](File::open), [`create`](File::create), [`create_new`](File::create_new), [`options`](File::options) |
//! | at the position of the file | [`read`](File::read), [`read_exact`](File::read_exact), [`read_to_end`](File::read_to_end), [`read_to_string`](File::read_to_string), [`read_vectored`](File::read_vectored), [`write`](File::write), [`write_all`](File::write_all), [`write_vectored`](File::write_vectored) |
//! | at an offset | [`read_at`](File::read_at), [`read_exact_at`](File::read_exact_at), [`write_at`](File::write_at), [`write_all_at`](File::write_all_at) |
//! | about the file | [`metadata`](File::metadata), [`set_len`](File::set_len), [`sync_all`](File::sync_all), [`sync_data`](File::sync_data), [`lock`](File::lock), [`lock_shared`](File::lock_shared) |
//! | locked while it is held | [`FileLock::lock`], [`FileLock::try_lock`], and with options [`open_locked`](OpenOptions::open_locked), [`try_open_locked`](OpenOptions::try_open_locked) |
//! | not `async` | [`seek`](File::seek) and its kin, [`try_lock`](File::try_lock), [`try_lock_shared`](File::try_lock_shared), [`unlock`](File::unlock), [`set_permissions`](File::set_permissions), [`set_times`](File::set_times), [`set_modified`](File::set_modified), [`try_clone`](File::try_clone) |
//!
//! # What is different
//!
//! - What makes a file takes the ring as its first argument, and it belongs to the thread of that ring.
//! - A buffer is handed over and comes back with the result, also after an error. What is read takes the place of what was in it, up to
//!   its whole room: hand in [`into_spare`](gatotkaca_iouring_contracts::buf::IoBufMut::into_spare) to append, or
//!   [`into_slice_mut(..n)`](gatotkaca_iouring_contracts::buf::IoBufMut::into_slice_mut) for a limit.
//! - [`Clone`] gives another handle of the same file, for another task. `try_clone` duplicates the file descriptor, as in the standard
//!   library. Either way the position is the same one.
//! - **The position is for one call at a time.** Two at once, or a `seek` while one is in flight, have no order among them. For several tasks use the
//!   methods with an offset.
//! - **A future that is dropped before it ended** is cancelled, but the kernel can have done the work, or still be at it: nobody knows then how much
//!   was written, nor where the position is or will be. Go on with the methods that take an offset.
//! - What is not `async` is the system call itself, made at once: io_uring has no operation for it. `seek` and `try_clone` wait for nothing.
//!   The locks, `set_permissions` and `set_times` can wait for the server of a file system on a network, and the last two for the disk: call them
//!   elsewhere if that matters, with a `try_clone` of the [`std::fs::File`].
//! - [`lock`](File::lock) and [`lock_shared`](File::lock_shared) try again after a pause, the setting
//!   [`lock_retry`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.lock_retry), and sleep on the ring meanwhile. So they are in no line,
//!   and who takes the lock in between comes first. Dropping the future gives up, and leaves no lock behind.
//! - [`FileLock`] is not in the standard library: a guard for a file that is there to be locked. It also excludes programs that lock with `fcntl(2)`.
//! - [`Metadata`] is a type of its own, as only the standard library can make its own, with the methods of [`std::fs::Metadata`] and of
//!   [`MetadataExt`](std::os::unix::fs::MetadataExt).
//! - The file is closed when its last handle is gone, which is a `close(2)`. [`close`](File::close) does it through the ring, and tells of an error.
//! - There is no `flush`: nothing is kept back here, and in the standard library it does nothing.
//!
//! # As a stream of chunks
//!
//! [`read_file`](crate::read_file) takes a [`File`], and brings it in `BytesMut` with the next read under way: the way for a large one. It does not use
//! the position. [`Pool::read`](crate::Pool::read) takes one that is a pipe or a terminal.
//!
//! ```
//! # #[path = "../../../gatotkaca-iouring-core/tests/common/mod.rs"] mod common;
//! use gatotkaca_iouring_core::ring::Handle;
//! use gatotkaca_iouring_streams::{fs::File, read_file};
//!
//! async fn copy(ring: &Handle, from: &File, to: &File) -> std::io::Result<()> {
//!     // What is written is taken out of the chunk, and not copied.
//!     read_file(ring, from, ..).for_each(async |chunk| to.write_all(chunk.split()).await.0).await
//! }
//! # let ring = gatotkaca_iouring_scheduler::Scheduler::new(8)?;
//! # let path = std::env::temp_dir().join(format!("gatotkaca-iouring-streams-copy-{}", std::process::id()));
//! # let copied = common::block_on(&ring, async {
//! #     copy(&ring, &File::open(&ring, "Cargo.toml").await?, &File::create(&ring, &path).await?).await?;
//! #     std::fs::read(&path)
//! # });
//! # std::fs::remove_file(&path)?;
//! # assert_eq!(copied?, std::fs::read("Cargo.toml")?);
//! # Ok::<(), std::io::Error>(())
//! ```

mod file;
mod lock;
mod metadata;
mod options;

pub use self::{
    file::File,
    lock::FileLock,
    metadata::{FileType, Metadata},
    options::OpenOptions,
};
