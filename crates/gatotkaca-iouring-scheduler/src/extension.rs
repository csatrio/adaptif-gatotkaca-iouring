//! Code that runs at fixed points of the scheduler.

use std::{io, rc::Rc, task::Waker, time::Duration};

use gatotkaca_iouring_contracts::{builder::GkRingBuilder, work::Wait};
use gatotkaca_iouring_core::ring::Handle;

/// How a round began.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Entered {
    /// The kernel was not entered: there was no reason to.
    No,
    /// It was, without waiting.
    Submit,
    /// It was, to sleep.
    Wait,
}

/// What a round did. A round is one time that the kernel is entered, or not for want of a reason, and all the completions that are there
/// then.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Round {
    /// How it began.
    pub entered: Entered,
    /// How many completions it dealt with.
    pub completions: usize,
    /// How many rounds came before it in the same call of `submit` or `park`, because of [`Extension::again`].
    pub repeats: u32,
    /// How often a full submission queue was submitted since the last round, to make room for an operation.
    pub early_submits: u32,
}

/// Code that runs at fixed points while the ring is driven.
///
/// It is a type parameter of [`Scheduler`](crate::Scheduler), called statically, so a method left at its default costs nothing. Two
/// extensions combine as a tuple. To choose at run time, use `Rc<dyn Extension>`.
///
/// Every method is called while the ring's state is free, so it may use the [`Handle`]. An extension is dropped after the
/// ring is closed: memory registered with the kernel can live in it. If the kernel is not done with everything then, because the
/// shutdown took too long or panicked, the extension is leaked instead.
///
/// # The advanced features
///
/// An extension is the place for what a feature of [`advanced`](gatotkaca_iouring_core::advanced) needs for the whole ring:
///
/// | Feature | In an extension |
/// |---|---|
/// | `SqPoll`, `IoPoll`, more completions for multishot operations | [`settings`](Self::settings) |
/// | registered buffers and files, `let_kernel_pick`, `max_workers` | [`attached`](Self::attached); the memory lives in the extension |
/// | groups of buffers the kernel picks from | `register_buf_ring` in [`attached`](Self::attached); those given back are handed over in [`publish`](Self::publish), many at once |
/// | wakes from other threads by message | an inbox and its `InboxAddress` in [`attached`](Self::attached); its owner wakes the tasks |
/// | wakes from other threads by `futex_wait` | started in [`before_sleep`](Self::before_sleep), if it is not running |
/// | starting a multishot operation again that ended for want of buffers | [`after_reap`](Self::after_reap) |
///
/// # What a runtime needs
///
/// | Feature | In an extension |
/// |---|---|
/// | timers | none: the ring has some (`gatotkaca-iouring-timers`). For others [`limit`](Self::limit), to sleep no longer than until the next, and [`after_reap`](Self::after_reap), to wake those that are due |
/// | waiting for several completions at once | [`wait`](Self::wait) |
/// | submitting while tasks still run, every so many entries | [`settings`](Self::settings): a queue of so many `entries` |
/// | fetching what the kernel has ready behind the first completions | [`again`](Self::again), with [`Handle::backlog`] |
/// | waking some tasks before others, by the size of what they received | [`wake`](Self::wake) |
/// | counters | [`after_reap`](Self::after_reap), which is told of the [`Round`], and [`Handle::backlog`] |
/// | a queue of wakers for other threads, told only while the ring sleeps | [`before_sleep`](Self::before_sleep) and [`after_reap`](Self::after_reap) |
/// | writes that finish before the ring goes | [`hold_shutdown`](Self::hold_shutdown) |
///
/// What is about one operation needs no extension: chains, time limits, zero-copy sends. With `IoPoll` nothing that waits can be
/// started, and `park` does not sleep: of the ways to be woken only messages are left.
///
/// ```
/// use std::{io, time::Duration};
/// use gatotkaca_iouring_contracts::builder::SqPoll;
/// use gatotkaca_iouring_core::{advanced::{let_kernel_pick, register_files}, ring::Handle};
/// use gatotkaca_iouring_scheduler::{Extension, GkRingBuilder, Scheduler};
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

    /// The ring is about to be driven and may enter the kernel, at the start of each round. The place to start operations that are to go
    /// along.
    fn before_enter(&self, ring: &Handle) {
        let _ = ring;
    }

    /// The last thing before the kernel may be entered, every time and for whatever reason: also when a full queue is submitted while a
    /// task starts an operation, and while the ring shuts down. Also once after [`attached`](Self::attached). The place to let the kernel see what was only written to memory it
    /// shares, such as the buffers that were given back.
    ///
    /// With `SqPoll` the kernel takes entries at any time, without being entered: an operation can then come before what is only
    /// published here. What it needs is published before it is started.
    ///
    /// Nothing may be started here: there can be no room for it, and making some calls this again.
    fn publish(&self) {}

    /// `park` is about to sleep, before [`before_enter`](Self::before_enter). Return false if there is work: it then only
    /// submits. The place to start what will end the sleep.
    ///
    /// `park` can still find a reason not to sleep, such as the other extension of a tuple. What is noted here is taken back in
    /// [`after_reap`](Self::after_reap), which comes in any case.
    fn before_sleep(&self, ring: &Handle) -> bool {
        let _ = ring;
        true
    }

    /// How to sleep. `configured` is the setting [`wait`](GkRingBuilder#structfield.wait); return it to keep that.
    fn wait(&self, configured: Wait) -> Wait {
        configured
    }

    /// How long to sleep at most, when `asked` is what the caller of `park` allows: `Duration::MAX` if there is no limit. A longer time
    /// than that counts as the same.
    fn limit(&self, asked: Duration) -> Duration {
        asked
    }

    /// `park` slept and is awake again; the completions are not looked at yet.
    fn after_wait(&self, ring: &Handle) {
        let _ = ring;
    }

    /// The completions there were are delivered: the end of `round`.
    fn after_reap(&self, ring: &Handle, round: Round) {
        let _ = (ring, round);
    }

    /// Whether to have another round at once, which does not wait, after `round`. It comes only if there is a reason to enter the
    /// kernel. Without an end to it the tasks never run: count the [`repeats`](Round#structfield.repeats), and stop at a round
    /// without completions.
    ///
    /// The kernel does the work of only some completions each time it is entered. With another round the tasks find the rest too.
    fn again(&self, ring: &Handle, round: Round) -> bool {
        let _ = (ring, round);
        false
    }

    /// Wake the task whose operation completed with `res`.
    fn wake(&self, waker: Waker, res: i32) {
        let _ = res;
        waker.wake();
    }

    /// The ring is being dropped. What is in flight is cancelled next, unless [`hold_shutdown`](Self::hold_shutdown) puts that off,
    /// and nothing can be started then.
    fn shutdown(&self, ring: &Handle) {
        let _ = ring;
    }

    /// Whether to wait before what is in flight is cancelled, for something that should end by itself. Asked after
    /// [`shutdown`](Self::shutdown) and again after each round, with how long that lasted already. The ring is driven meanwhile as by
    /// `park`, so everything in flight goes on. Nothing else limits this time: say false once it was long enough.
    fn hold_shutdown(&self, ring: &Handle, waited: Duration) -> bool {
        let _ = (ring, waited);
        false
    }
}

/// No extension.
impl Extension for () {}

/// Both extensions, the first one first. `wake` is only for the first. For `settings`, `wait` and `limit` the first has the last word: it
/// is given the answer of the second. It is enough if one wants another round or holds the shutdown.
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

    fn publish(&self) {
        self.0.publish();
        self.1.publish();
    }

    fn before_sleep(&self, ring: &Handle) -> bool {
        // Both are asked: each may have something to start.
        self.0.before_sleep(ring) & self.1.before_sleep(ring)
    }

    fn wait(&self, configured: Wait) -> Wait {
        self.0.wait(self.1.wait(configured))
    }

    fn limit(&self, asked: Duration) -> Duration {
        self.0.limit(self.1.limit(asked))
    }

    fn after_wait(&self, ring: &Handle) {
        self.0.after_wait(ring);
        self.1.after_wait(ring);
    }

    fn after_reap(&self, ring: &Handle, round: Round) {
        self.0.after_reap(ring, round);
        self.1.after_reap(ring, round);
    }

    fn again(&self, ring: &Handle, round: Round) -> bool {
        self.0.again(ring, round) | self.1.again(ring, round)
    }

    fn wake(&self, waker: Waker, res: i32) {
        self.0.wake(waker, res);
    }

    fn shutdown(&self, ring: &Handle) {
        self.0.shutdown(ring);
        self.1.shutdown(ring);
    }

    fn hold_shutdown(&self, ring: &Handle, waited: Duration) -> bool {
        self.0.hold_shutdown(ring, waited) | self.1.hold_shutdown(ring, waited)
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

    fn publish(&self) {
        (**self).publish();
    }

    fn before_sleep(&self, ring: &Handle) -> bool {
        (**self).before_sleep(ring)
    }

    fn wait(&self, configured: Wait) -> Wait {
        (**self).wait(configured)
    }

    fn limit(&self, asked: Duration) -> Duration {
        (**self).limit(asked)
    }

    fn after_wait(&self, ring: &Handle) {
        (**self).after_wait(ring);
    }

    fn after_reap(&self, ring: &Handle, round: Round) {
        (**self).after_reap(ring, round);
    }

    fn again(&self, ring: &Handle, round: Round) -> bool {
        (**self).again(ring, round)
    }

    fn wake(&self, waker: Waker, res: i32) {
        (**self).wake(waker, res);
    }

    fn shutdown(&self, ring: &Handle) {
        (**self).shutdown(ring);
    }

    fn hold_shutdown(&self, ring: &Handle, waited: Duration) -> bool {
        (**self).hold_shutdown(ring, waited)
    }
}
