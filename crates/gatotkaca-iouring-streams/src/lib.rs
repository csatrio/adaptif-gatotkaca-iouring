//! Files and sockets as streams of chunks, each in a [`BytesMut`] that the kernel wrote to: nothing is copied.
//!
//! | To read | Use | How |
//! |---|---|---|
//! | a file with an end, such as one on a disk | [`read_file`] | one read after another, the next under way while a chunk is worked on |
//! | a socket | [`Pool::recv`] | multishot: one entry for all that comes |
//! | a socket for messages, each with its sender | [`Pool::recv_from`] | the same, and an empty message is no end |
//! | a pipe, a terminal | [`Pool::read`] | the same |
//!
//! The sockets themselves, as the standard library has them: [`net`].
//!
//! A UDP server, with one entry for all messages:
//!
//! ```
//! # #[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"] mod common;
//! use gatotkaca_iouring_contracts::socket::SocketOptions;
//! use gatotkaca_iouring_core::ring::Handle;
//! use gatotkaca_iouring_streams::{Pool, net::UdpSocket};
//!
//! /// Sends every message back to whom it is from.
//! async fn echo(ring: &Handle, server: UdpSocket) -> std::io::Result<()> {
//!     let pool = Pool::new(ring, 0)?;
//!     pool.recv_from(&server)?.for_each(async |message, from| server.send_to(message.split(), from).await.0.map(drop)).await
//! }
//! # let ring = gatotkaca_iouring_scheduler::Scheduler::new(8)?;
//! # let (server, client) = (UdpSocket::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?, std::net::UdpSocket::bind("127.0.0.1:0")?);
//! # client.send_to(b"hello", server.local_addr()?)?;
//! # let mut echo = std::pin::pin!(echo(&ring, server));
//! # for _ in 0..5 {
//! #     assert!(common::poll_once(&mut echo).is_pending());
//! #     ring.park_timeout(std::time::Duration::from_millis(5))?;
//! # }
//! # client.set_read_timeout(Some(std::time::Duration::from_secs(1)))?;
//! # assert_eq!(client.recv(&mut [0; 9])?, 5);
//! # Ok::<(), std::io::Error>(())
//! ```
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
//! # #[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"] mod common;
//! use gatotkaca_iouring_core::{fs, ring::SharedFd};
//! use gatotkaca_iouring_scheduler::Scheduler;
//! use gatotkaca_iouring_streams::read_file;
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

// Without the feature `io` only the buffers of `bytes` are built, which need no ring.
#[cfg(feature = "io")]
mod buffers;
#[cfg(feature = "io")]
mod file;
#[cfg(feature = "io")]
pub mod net;
#[cfg(feature = "io")]
mod pool;
pub mod ring_bytes;

pub use bytes::{self, BytesMut};

#[cfg(feature = "io")]
pub use self::{
    file::{FileReader, read_file},
    pool::{MESSAGE_HEAD, Messages, Pool, Receiver},
};

/// Memory with room for one chunk and no more: a `BytesMut` can have more than it was asked for.
#[cfg(feature = "io")]
type Room = gatotkaca_iouring_contracts::buf::Slice<BytesMut, ring_bytes::ForBytes>;
