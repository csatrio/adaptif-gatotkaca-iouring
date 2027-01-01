//! The ring of `io-uring` together with its one [`Submitter`].

use std::{ops::Deref, ptr::NonNull};

use io_uring::{IoUring, Submitter, cqueue::CompletionQueue, squeue::SubmissionQueue};

/// An `IoUring` that keeps its `Submitter`. `io-uring` makes a new one for each call, but only the one that registered the descriptor of
/// the ring knows of it and enters the kernel with it.
///
/// What the `unsafe` here rests on: the ring is on the heap and stays there until `drop`; it is only ever borrowed shared, so that the
/// submitter may refer to it all that time; and the two queues are handed out by `&mut self`, so there is at most one of each.
pub(super) struct Uring {
    /// Refers to `ring`. Never handed out for longer than a borrow of this value.
    submitter: Submitter<'static>,
    /// From `Box::leak`.
    ring: NonNull<IoUring>,
}

impl Uring {
    pub(super) fn new(ring: IoUring) -> Self {
        let ring = NonNull::from(Box::leak(Box::new(ring)));
        // SAFETY: the ring was just leaked. It is freed only in `drop`, after which the submitter is not used.
        let submitter = unsafe { ring.as_ref() }.submitter();
        Self { submitter, ring }
    }

    #[inline]
    pub(super) fn submission(&mut self) -> SubmissionQueue<'_> {
        // SAFETY: the ring lives as long as `self`, and the borrow of `self` keeps this the only one.
        unsafe { self.ring.as_ref().submission_shared() }
    }

    #[inline]
    pub(super) fn completion(&mut self) -> CompletionQueue<'_> {
        // SAFETY: as for `submission`.
        unsafe { self.ring.as_ref().completion_shared() }
    }

    #[inline]
    pub(super) fn submitter(&mut self) -> &mut Submitter<'static> {
        &mut self.submitter
    }
}

impl Deref for Uring {
    type Target = IoUring;

    fn deref(&self) -> &IoUring {
        // SAFETY: the ring lives as long as `self`, and is only borrowed shared.
        unsafe { self.ring.as_ref() }
    }
}

impl Drop for Uring {
    fn drop(&mut self) {
        // A registered descriptor would keep the ring open in the kernel, and one of the few places of this thread, until the thread
        // ends. If there is none this only says so.
        let _ = self.submitter.unregister_ring_fd();
        // SAFETY: from `Box::leak`, and freed only here. The submitter has nothing to drop and is not used again.
        drop(unsafe { Box::from_raw(self.ring.as_ptr()) });
    }
}
