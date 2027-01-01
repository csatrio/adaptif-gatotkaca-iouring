//! Closing the ring at the end of a scheduler's life: what waits is told, and the kernel finishes what is in flight.

use std::{
    mem::ManuallyDrop,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
};

use crate::extension::Extension;
use crate::scheduler::Scheduler;

/// Closes the ring at the end of the shutdown, also if that panics. What the kernel is not done with can use memory of the extension:
/// that is then never dropped.
struct Closing<'a, X: Extension>(&'a Scheduler<X>);

impl<X: Extension> Drop for Closing<'_, X> {
    fn drop(&mut self) {
        // Held before the ring closes, which drops wakers: code that can panic.
        let extension = ManuallyDrop::new(self.0.extension.clone());
        if self.0.ring.close() == 0 {
            drop(ManuallyDrop::into_inner(extension));
        }
    }
}

/// Tells all that still wait that the ring is closed, also if the shutdown panics or one of them does: there is no next call that would go
/// on with the others.
struct Farewell<'a, X: Extension>(&'a Scheduler<X>);

impl<X: Extension> Drop for Farewell<'_, X> {
    fn drop(&mut self) {
        let (scheduler, pending) = (self.0, &self.0.pending);
        let mut panics = Vec::new();
        // What panics here while the thread already does would end the process.
        let mut keep = |ended: std::thread::Result<()>| panics.extend(ended.err());
        // Nothing can be added any more. The ring left a piece for each that waited for something in flight, as it closed.
        while !pending.is_empty() {
            keep(catch_unwind(AssertUnwindSafe(|| _ = scheduler.deliver())));
        }
        for _ in 0..pending.line.len() {
            keep(catch_unwind(AssertUnwindSafe(|| pending.line.wake(1))));
        }
        // It wakes all, also behind one that panics, and what that panicked with is handed on as the others are.
        keep(catch_unwind(AssertUnwindSafe(|| pending.timers.close())));
        // The first is the one that would have come without the others.
        if let Some(first) = panics.into_iter().next()
            && !std::thread::panicking()
        {
            resume_unwind(first);
        }
    }
}

impl<X: Extension> Drop for Scheduler<X> {
    fn drop(&mut self) {
        // Dropped in the opposite order: the ring is closed first.
        let _farewell = Farewell(self);
        let _closing = Closing(self);
        self.extension.shutdown(&self.ring);
        self.hold();
        self.drain();
    }
}
