//! Files and sockets as streams of chunks, each in a [`BytesMut`] that the kernel wrote to: nothing is copied.
//!
//! | To read | Use | How |
//! |---|---|---|
//! | a file with an end, such as one on a disk | [`read_file`] | one read after another, the next under way while a chunk is worked on |
//! | a socket | [`Pool::recv`] | multishot: one entry for all that comes |
//! | a pipe, a terminal | [`Pool::read`] | the same |
//!
//! The sockets themselves, as the standard library has them: [`net`].
//!
//! The kernel has no multishot read for files with an end: it refuses one with `EBADFD`.
//!
//! # Chunks
//!
//! `next` lends a chunk. What is still in it at the following call is gone, and its memory is read into again, without the allocator. To
//! keep a chunk, take it: [`split`](BytesMut::split) hands out the bytes and [`std::mem::take`] the whole buffer. New memory
//! comes in its place.
//!
//! # As a task
//!
//! `for_each` is one future that hands every chunk to a handler, to be spawned on any executor of the thread:
//!
//! ```
//! # #[path = "../../gk-ring-core/tests/common/mod.rs"] mod common;
//! use gk_ring_core::{fs, ring::SharedFd};
//! use gk_ring_scheduler::Scheduler;
//! use gk_ring_streams::read_file;
//!
//! async fn count_lines(ring: &Scheduler, path: &str) -> std::io::Result<usize> {
//!     let file = fs::open(ring, path, &fs::OpenOptions::new().read(true)).await?;
//!     let mut lines = 0;
//!     read_file(ring, &file, ..)
//!         .for_each(async |chunk| {
//!             lines += chunk.iter().filter(|&&byte| byte == b'\n').count();
//!             std::io::Result::Ok(())
//!         })
//!         .await?;
//!     Ok(lines)
//! }
//! # let ring = Scheduler::new(8)?;
//! # assert_eq!(common::block_on(&ring, count_lines(&ring, "Cargo.toml"))?, std::fs::read_to_string("Cargo.toml")?.lines().count());
//! # Ok::<(), std::io::Error>(())
//! ```

mod buffers;
mod file;
pub mod net;
mod pool;

pub use bytes::{self, BytesMut};

pub use self::{
    file::{FileReader, read_file},
    pool::{Pool, Receiver},
};

/// Memory with room for one chunk and no more: a `BytesMut` can have more than it was asked for.
type Room = gk_ring_contracts::buf::Slice<BytesMut, gk_ring_bytes::ForBytes>;
