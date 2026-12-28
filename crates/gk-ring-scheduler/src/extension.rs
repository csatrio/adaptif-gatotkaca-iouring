//! Code that runs at fixed points of the scheduler.

use std::{io, rc::Rc, task::Waker};

#[cfg(doc)]
use gk_ring_contracts::builder::GkRingBuilder;
use gk_ring_contracts::work::Wait;
use gk_ring_core::ring::Handle;

/// Code that runs at fixed points while the ring is driven.
///
/// It is a type parameter of [`Scheduler`](crate::Scheduler), called statically, so a method left at its default costs nothing. Two
/// extensions combine as a tuple. To choose at run time, use `Rc<dyn Extension>`.
///
/// Every method is called while the ring's state is free, so it may use the [`Handle`]. An extension is dropped after the
/// ring is closed: memory registered with the kernel can live in it.
pub trait Extension {
    /// The ring was built. An error makes the build fail.
    fn attached(&self, ring: &Handle) -> io::Result<()> {
        let _ = ring;
        Ok(())
    }

    /// The ring is about to be driven and may enter the kernel. Not called when a full queue is submitted early.
    fn before_enter(&self, ring: &Handle) {
        let _ = ring;
    }

    /// `park` is about to sleep, before [`before_enter`](Self::before_enter). Return false if there is work: it then only
    /// submits. The place to start what will end the sleep.
    fn before_sleep(&self, ring: &Handle) -> bool {
        let _ = ring;
        true
    }

    /// How to sleep. `configured` is the setting [`wait`](GkRingBuilder#structfield.wait); return it to keep that.
    fn wait(&self, configured: Wait) -> Wait {
        configured
    }

    /// `park` slept and is awake again; the completions are not looked at yet.
    fn after_wait(&self, ring: &Handle) {
        let _ = ring;
    }

    /// The completions there were are delivered.
    fn after_reap(&self, ring: &Handle) {
        let _ = ring;
    }

    /// Wake the task whose operation completed with `res`.
    fn wake(&self, waker: Waker, res: i32) {
        let _ = res;
        waker.wake();
    }

    /// The ring is being dropped. What is in flight is cancelled next, and nothing can be started after this.
    fn shutdown(&self, ring: &Handle) {
        let _ = ring;
    }
}

/// No extension.
impl Extension for () {}

/// Both extensions, the first one first. `wake` is only for the first. For `wait` the first has the last word: it is given the
/// answer of the second.
impl<A: Extension, B: Extension> Extension for (A, B) {
    fn attached(&self, ring: &Handle) -> io::Result<()> {
        self.0.attached(ring)?;
        self.1.attached(ring)
    }

    fn before_enter(&self, ring: &Handle) {
        self.0.before_enter(ring);
        self.1.before_enter(ring);
    }

    fn before_sleep(&self, ring: &Handle) -> bool {
        // Both are asked: each may have something to start.
        self.0.before_sleep(ring) & self.1.before_sleep(ring)
    }

    fn wait(&self, configured: Wait) -> Wait {
        self.0.wait(self.1.wait(configured))
    }

    fn after_wait(&self, ring: &Handle) {
        self.0.after_wait(ring);
        self.1.after_wait(ring);
    }

    fn after_reap(&self, ring: &Handle) {
        self.0.after_reap(ring);
        self.1.after_reap(ring);
    }

    fn wake(&self, waker: Waker, res: i32) {
        self.0.wake(waker, res);
    }

    fn shutdown(&self, ring: &Handle) {
        self.0.shutdown(ring);
        self.1.shutdown(ring);
    }
}

impl<T: Extension + ?Sized> Extension for Rc<T> {
    fn attached(&self, ring: &Handle) -> io::Result<()> {
        (**self).attached(ring)
    }

    fn before_enter(&self, ring: &Handle) {
        (**self).before_enter(ring);
    }

    fn before_sleep(&self, ring: &Handle) -> bool {
        (**self).before_sleep(ring)
    }

    fn wait(&self, configured: Wait) -> Wait {
        (**self).wait(configured)
    }

    fn after_wait(&self, ring: &Handle) {
        (**self).after_wait(ring);
    }

    fn after_reap(&self, ring: &Handle) {
        (**self).after_reap(ring);
    }

    fn wake(&self, waker: Waker, res: i32) {
        (**self).wake(waker, res);
    }

    fn shutdown(&self, ring: &Handle) {
        (**self).shutdown(ring);
    }
}
