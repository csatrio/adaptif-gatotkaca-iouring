//! Code that runs at fixed points of the scheduler.

use std::{io, rc::Rc, task::Waker};

use gk_ring_contracts::{builder::GkRingBuilder, work::Wait};
use gk_ring_core::ring::Handle;

/// Code that runs at fixed points while the ring is driven.
///
/// It is a type parameter of [`Scheduler`](crate::Scheduler), called statically, so a method left at its default costs nothing. Two
/// extensions combine as a tuple. To choose at run time, use `Rc<dyn Extension>`.
///
/// Every method is called while the ring's state is free, so it may use the [`Handle`]. An extension is dropped after the
/// ring is closed: memory registered with the kernel can live in it.
///
/// # The advanced features
///
/// An extension is the place for what a feature of [`advanced`](gk_ring_core::advanced) needs for the whole ring:
///
/// | Feature | In an extension |
/// |---|---|
/// | `SqPoll`, `IoPoll`, more completions for multishot operations | [`settings`](Self::settings) |
/// | registered buffers and files, `let_kernel_pick`, `max_workers` | [`attached`](Self::attached); the memory lives in the extension |
/// | groups of buffers the kernel picks from | `register_buf_ring` in [`attached`](Self::attached); those given back are published in [`before_enter`](Self::before_enter), many at once |
/// | wakes from other threads by message | an inbox and its `InboxAddress` in [`attached`](Self::attached); its owner wakes the tasks |
/// | wakes from other threads by `futex_wait` | started in [`before_sleep`](Self::before_sleep), if it is not running |
/// | starting a multishot operation again that ended for want of buffers | [`after_reap`](Self::after_reap) |
///
/// What is about one operation needs no extension: chains, time limits, zero-copy sends. With `IoPoll` nothing that waits can be
/// started, and `park` does not sleep: of the ways to be woken only messages are left.
///
/// ```
/// use std::{io, time::Duration};
/// use gk_ring_core::{advanced::{SqPoll, let_kernel_pick, register_files}, ring::Handle};
/// use gk_ring_scheduler::{Extension, GkRingBuilder, Scheduler};
///
/// /// A table of files whose slots the kernel hands out, on a ring whose entries a thread of the kernel takes.
/// struct Files(u32);
///
/// impl Extension for Files {
///     fn settings(&self, configured: GkRingBuilder) -> GkRingBuilder {
///         configured.sq_poll(SqPoll::On { idle: Duration::from_millis(10) })
///     }
///
///     fn attached(&self, ring: &Handle) -> io::Result<()> {
///         register_files(ring, self.0)?;
///         let_kernel_pick(ring, 0, self.0)
///     }
/// }
///
/// let ring = Scheduler::build(&GkRingBuilder::new().entries(64), Files(16))?;
/// assert_ne!(ring.settings().sq_poll, SqPoll::Off);
/// # Ok::<(), io::Error>(())
/// ```
pub trait Extension {
    /// The ring is about to be built with `configured`, the settings of the caller. Return them with what this extension needs to be
    /// otherwise, and leave the rest: the caller chose it. [`Handle::settings`] has the answer.
    fn settings(&self, configured: GkRingBuilder) -> GkRingBuilder {
        configured
    }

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

/// Both extensions, the first one first. `wake` is only for the first. For `settings` and `wait` the first has the last word: it
/// is given the answer of the second.
impl<A: Extension, B: Extension> Extension for (A, B) {
    fn settings(&self, configured: GkRingBuilder) -> GkRingBuilder {
        self.0.settings(self.1.settings(configured))
    }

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
    fn settings(&self, configured: GkRingBuilder) -> GkRingBuilder {
        (**self).settings(configured)
    }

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
