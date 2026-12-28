//! What a crate on top of the ring can plug in, beside operations of its own ([`Operation`](super::Operation)).

use std::{io, rc::Rc, task::Waker, time::Duration};

use super::Handle;

/// Names what was started with [`Handle::start_entries`] or [`Handle::open_inbox`]. A token whose work has ended names
/// nothing: using it does nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Token(pub(super) u64);

impl Token {
    /// The `user_data` of a completion for this token's owner, e.g. for a message another ring sends to an inbox.
    pub fn user_data(self) -> u64 {
        self.0
    }
}

/// How [`Ring::park`](super::Ring::park) waits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Wait {
    /// Sleep until this many completions are there.
    pub completions: u32,
    /// After this long, one completion is enough (`IORING_FEAT_MIN_TIMEOUT`). Zero: no such limit.
    pub at_most: Duration,
}

impl Default for Wait {
    fn default() -> Self {
        Self { completions: 1, at_most: Duration::ZERO }
    }
}

/// Code that runs at fixed points while the ring is driven.
///
/// It is a type parameter of [`Ring`](super::Ring), called statically, so a method left at its default costs nothing. Two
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

    /// How to sleep.
    fn wait(&self) -> Wait {
        Wait::default()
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

/// Both extensions, the first one first. `wait` and `wake` can have only one answer: that of the first.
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

    fn wait(&self) -> Wait {
        self.0.wait()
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

    fn wait(&self) -> Wait {
        (**self).wait()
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
