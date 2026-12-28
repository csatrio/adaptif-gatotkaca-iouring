//! Every setting of a ring and of what drives it, with its default. No other place of these crates decides such a value.

use std::time::Duration;

use crate::work::Wait;

/// The settings of a ring. `Ring::build` of `gk-ring-core` and `Scheduler::build` of `gk-ring-scheduler` take it, and so can a
/// scheduler of your own: the fields are public. Each has a setter of the same name. One can build many rings.
///
/// Every field has a value from the start; a setter only changes it.
///
/// ```
/// use std::time::Duration;
/// use gk_ring_contracts::builder::GkRingBuilder;
///
/// let settings = GkRingBuilder::new().entries(256).completions(8192).shutdown_wait(Duration::from_secs(30));
/// assert_eq!((settings.entries, settings.completions), (256, 8192));
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct GkRingBuilder {
    /// The size of the submission queue: how many entries fit between two submits. The kernel rounds it up to a power of two.
    /// Default: 1024.
    pub entries: u32,
    /// The size of the completion queue, and of the ring's table of what is open: each operation, started group of entries and
    /// inbox takes one slot of it, from its start until its future returned or was dropped, its last completion came, or it was
    /// closed. The table is made with the ring and never grows. When every slot is in use a scheduler makes operations wait for one,
    /// and groups and inboxes are refused with `OutOfMemory`. So this is for as much as is open at once, such as a read on each of
    /// many idle connections.
    ///
    /// The kernel rounds it up to a power of two, has at most 65536, and refuses one smaller than the submission queue. Default:
    /// 2048, and at least twice what the setter [`entries`](Self::entries) is given.
    ///
    /// The kernel wants the memory of each of the two queues in one piece: 64 bytes for each entry and 16 for each completion. From
    /// some hundred KiB on, building a ring can fail with `ENOMEM` while much memory is free in smaller pieces. Such rings are best
    /// built when the program starts.
    pub completions: u32,
    /// When the kernel finishes the work of completions. Default: [`TaskRun::Deferred`].
    pub task_run: TaskRun,
    /// Whether the kernel goes on with the entries behind one that it refuses. If not, they go with the next submit.
    /// Default: true.
    pub submit_all: bool,
    /// How often a scheduler submits a full submission queue to make room for an operation, before that ends with `EBUSY`. Zero:
    /// starting an operation never enters the kernel. Default: 8.
    pub full_queue_submits: u32,
    /// Whether `fs::open` always adds `O_CLOEXEC`. If not, a program this process starts inherits the file, unless the options ask
    /// for the flag. Default: true, the safe choice.
    pub open_close_on_exec: bool,
    /// Whether `net::accept` always adds `SOCK_CLOEXEC`. If not, a program this process starts inherits the connection, unless the
    /// call asks for the flag. Default: true, the safe choice.
    pub accept_close_on_exec: bool,
    /// Whether `net::send` always adds `MSG_NOSIGNAL`, so that a connection that is gone is the error `EPIPE` and not the signal
    /// `SIGPIPE`, which ends a process that does not handle it. Default: true, the safe choice. The kernel was seen to send no
    /// signal for io_uring either way (Linux 7.0): the setting then only says what it is asked.
    pub send_no_signal: bool,
    /// How a scheduler sleeps while there is nothing to do. Default: until one completion is there.
    pub wait: Wait,
    /// How long dropping a scheduler waits for the kernel to be done with what was cancelled. What it still uses then is leaked.
    /// `Duration::MAX`: as long as it takes. Default: 2 s.
    pub shutdown_wait: Duration,
    /// The longest single sleep of that wait. After it, what could not be cancelled is tried again. Default: 10 ms.
    pub shutdown_poll: Duration,
    /// The pause of that wait after an error of the kernel, so as not to spin on one that stays. Default: 1 ms.
    pub shutdown_error_pause: Duration,
}

impl Default for GkRingBuilder {
    fn default() -> Self {
        Self {
            entries: 1024,
            completions: 2048,
            task_run: TaskRun::Deferred,
            submit_all: true,
            full_queue_submits: 8,
            open_close_on_exec: true,
            accept_close_on_exec: true,
            send_no_signal: true,
            wait: Wait::default(),
            shutdown_wait: Duration::from_secs(2),
            shutdown_poll: Duration::from_millis(10),
            shutdown_error_pause: Duration::from_millis(1),
        }
    }
}

macro_rules! setters {
    ($($name:ident: $ty:ty),* $(,)?) => {$(
        #[doc = concat!("Set the field [`", stringify!($name), "`](#structfield.", stringify!($name), ").")]
        #[must_use]
        pub fn $name(mut self, $name: $ty) -> Self {
            self.$name = $name;
            self
        }
    )*};
}

impl GkRingBuilder {
    /// The defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the field [`entries`](#structfield.entries), and raise [`completions`](#structfield.completions) to twice as many if it
    /// is less. For a smaller completion queue, set that one afterwards.
    #[must_use]
    pub fn entries(mut self, entries: u32) -> Self {
        self.entries = entries;
        self.completions = self.completions.max(entries.saturating_mul(2));
        self
    }

    setters! {
        completions: u32,
        task_run: TaskRun,
        submit_all: bool,
        full_queue_submits: u32,
        open_close_on_exec: bool,
        accept_close_on_exec: bool,
        send_no_signal: bool,
        wait: Wait,
        shutdown_wait: Duration,
        shutdown_poll: Duration,
        shutdown_error_pause: Duration,
    }
}

/// When the kernel finishes the work of completions, which it does on the thread of the ring.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskRun {
    /// When the thread asks for completions (`IORING_SETUP_DEFER_TASKRUN`). The least interruption.
    Deferred,
    /// At the next system call of the thread, whichever it is (`IORING_SETUP_COOP_TASKRUN`).
    Cooperative,
    /// At once: the kernel interrupts the thread. Completions are there without a system call, at the cost of the rest.
    Immediate,
}
