//! Files with an end: one read after another, the next one under way while a chunk is worked on.

use std::{
    fmt,
    future::poll_fn,
    io, mem,
    ops::{Bound, RangeBounds},
    pin::Pin,
    task::Poll,
};

use crate::ring_bytes::ForBytes;
use bytes::BytesMut;
use gatotkaca_iouring_contracts::{buf::IoBufMut, errors::RingError, target::AsTarget};
use gatotkaca_iouring_core::{
    fs,
    ring::{Handle, Op, WhileAside},
};

use crate::room::Room;

/// Read the bytes `range` of `file` in order, or as many as there are: `..` for the whole file. Its own position is not used.
///
/// For a file with an end, on a disk or in memory. It is not for one opened with `O_DIRECT`, whose buffers have to be aligned.
///
/// The chunks have [`file_chunk`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.file_chunk) bytes, the last one fewer. It starts with the
/// first call of [`next`](FileReader::next). While a chunk is worked on, the next is read. Not more than one: the kernel reads ahead of a
/// file by itself, and more reads at once were not faster (`docs/ARCHITECTURE.md`, "Speed").
pub fn read_file<F: AsTarget + Clone>(ring: &Handle, file: &F, range: impl RangeBounds<u64>) -> FileReader<F> {
    let at = match range.start_bound() {
        Bound::Included(&at) => at,
        Bound::Excluded(&at) => at.saturating_add(1),
        Bound::Unbounded => 0,
    };
    let end = match range.end_bound() {
        Bound::Included(&end) => end.saturating_add(1),
        Bound::Excluded(&end) => end,
        Bound::Unbounded => u64::MAX,
    };
    let size = ring.settings().file_chunk.max(1);
    let (spare, chunk) = (BytesMut::new(), BytesMut::new());
    FileReader { ring: ring.clone(), file: file.clone(), reading: None, spare, chunk, at, end, size }
}

type Reading<F> = Op<fs::Read<F, Room, ForBytes>>;

/// A call that waits for a read. If it is given up, the read goes on without it.
struct Waits<'a, F: AsTarget + Clone>(&'a mut Reading<F>);

impl<F: AsTarget + Clone> Drop for Waits<'_, F> {
    fn drop(&mut self) {
        self.0.set_aside(WhileAside::GoesOn);
    }
}

/// The chunks of a file: see [`read_file`]. Dropping it cancels the read that is in flight.
pub struct FileReader<F: AsTarget + Clone> {
    ring: Handle,
    file: F,
    /// The read of the next chunk, at `at`.
    reading: Option<Reading<F>>,
    /// Memory for the read after that.
    spare: BytesMut,
    /// The last chunk handed out.
    chunk: BytesMut,
    at: u64,
    /// Where it stops at the latest.
    end: u64,
    size: u32,
}

impl<F: AsTarget + Clone> FileReader<F> {
    /// The next chunk, never an empty one, or `None` at the end. It is lent until the following call: see the [crate](crate).
    ///
    /// After an error the following call tries the same bytes again. A future that is dropped before it ended lost nothing.
    pub async fn next(&mut self) -> io::Result<Option<&mut BytesMut>> {
        let chunk = mem::take(&mut self.chunk);
        // Without room its memory was kept as a whole.
        if chunk.capacity() > 0 {
            self.spare = chunk;
        }
        self.start()?;
        let ring = &self.ring;
        let Some(reading) = &mut self.reading else { return Ok(None) };
        let ended = {
            let waits = Waits(reading);
            poll_fn(|cx| match Pin::new(&mut *waits.0).poll(cx) {
                Poll::Ready(ended) => Poll::Ready(Ok(ended)),
                // The ring was closed before the kernel was done with the read: nothing tells of its end any more.
                Poll::Pending if ring.is_closed() => Poll::Ready(Err(RingError::Closed)),
                Poll::Pending => Poll::Pending,
            })
            .await
        };
        // Given up with its memory, which the kernel may still use, if the ring is closed.
        self.reading = None;
        let (result, buf) = ended?;
        match result? {
            0 => {
                self.end = self.at;
                Ok(None)
            }
            n => {
                self.at += n as u64;
                self.chunk = buf.into_inner();
                // An error is not lost: the following call tries again, and tells.
                let _ = self.start();
                if let Some(reading) = &mut self.reading {
                    // The task can wait for a slot of the ring with what it does now, and this would keep one from it.
                    reading.set_aside(WhileAside::GoesOn);
                }
                Ok(Some(&mut self.chunk))
            }
        }
    }

    /// Hand every chunk to `handler` until the end, the first error of the file or one of the handler: a task of its own.
    pub async fn for_each<E: From<io::Error>>(mut self, mut handler: impl AsyncFnMut(&mut BytesMut) -> Result<(), E>) -> Result<(), E> {
        while let Some(chunk) = self.next().await? {
            handler(chunk).await?;
        }
        Ok(())
    }

    /// Start the next read, if none is in flight and there is more to read.
    fn start(&mut self) -> io::Result<()> {
        if self.reading.is_none() && self.at < self.end {
            let mut buf = mem::take(&mut self.spare);
            buf.clear();
            // If bytes of it were kept, this gets new memory.
            buf.reserve(self.size as usize);
            // It can have more room than was asked for.
            let len = (self.end - self.at).min(self.size.into());
            let buf = buf.into_slice_mut(..len as usize)?;
            self.reading = Some(fs::read_at(&self.ring, &self.file, buf, self.at));
        }
        Ok(())
    }
}

impl<F: AsTarget + Clone> fmt::Debug for FileReader<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileReader").field("at", &self.at).field("end", &self.end).finish_non_exhaustive()
    }
}
