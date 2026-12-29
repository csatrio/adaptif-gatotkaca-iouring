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
    /// One of them is kept for timers ([`timer_slot`](Self::timer_slot)).
    ///
    /// The kernel rounds it up to a power of two, has at most 65536, and refuses one smaller than the submission queue. Default:
    /// 2048, and at least twice what the setter [`entries`](Self::entries) is given.
    ///
    /// The kernel wants the memory of each of the two queues in one piece: 64 bytes for each entry and 16 for each completion. From
    /// some hundred KiB on, building a ring can fail with `ENOMEM` while much memory is free in smaller pieces. Such rings are best
    /// built when the program starts.
    pub completions: u32,
    /// When the kernel finishes the work of completions. Not used with [`sq_poll`](Self::sq_poll): its thread does that work then.
    /// Default: [`TaskRun::Deferred`].
    pub task_run: TaskRun,
    /// Whether a thread of the kernel takes the entries off the submission queue by itself. Default: [`SqPoll::Off`].
    pub sq_poll: SqPoll,
    /// Whether the kernel asks the device for completions instead of waiting for its interrupt. Only for rings that do nothing but read
    /// and write such files. Default: [`IoPoll::Off`].
    pub io_poll: IoPoll,
    /// Whether the ring registers its own descriptor, which saves about 40 ns of each system call (Linux 7.0). A thread has 16 places
    /// for that, which its rings share; a ring that finds none works without. So turn it off for rings that are not worth one, if a
    /// thread has more than 16. Closing the ring gives the place back. Default: true.
    pub register_ring_fd: bool,
    /// Whether the kernel goes on with the entries behind one that it refuses. If not, they go with the next submit.
    /// Default: true.
    pub submit_all: bool,
    /// How often a scheduler submits a full submission queue to make room for an operation, before that ends with `EBUSY`. Zero:
    /// starting an operation never enters the kernel. With [`sq_poll`](Self::sq_poll) any other number is the same: the scheduler
    /// waits until the thread of the kernel has made room, which it always does. Default: 8.
    pub full_queue_submits: u32,
    /// Whether `fs::open` always adds `O_CLOEXEC`. If not, a program this process starts inherits the file, unless the options ask
    /// for the flag. Default: true, the safe choice.
    pub open_close_on_exec: bool,
    /// Whether `net::accept` always adds `SOCK_CLOEXEC`. If not, a program this process starts inherits the connection, unless the
    /// call asks for the flag. Default: true, the safe choice.
    pub accept_close_on_exec: bool,
    /// Whether a `TcpListener` or `UnixListener` of `gk_ring_streams::net` accepts with one entry for all its connections (`IORING_ACCEPT_MULTISHOT`), and not
    /// with one for each. It begins with the first `accept` and goes on by itself, so a connection can be there before it is asked for. It keeps
    /// a slot of the ring and one more file descriptor for as long as the listener is there, but for
    /// [`stop_idle_multishot`](Self::stop_idle_multishot). Default: false.
    pub accept_multishot: bool,
    /// How many connections may wait there for a task to take them, with [`accept_multishot`](Self::accept_multishot). Then the listener stops,
    /// and goes on once they were taken; those that come meanwhile wait in the kernel, as they do without multishot. A few more can come before
    /// it has stopped. At least one. Default: 128.
    pub accept_ahead: u32,
    /// Whether a `UdpSocket` of `gk_ring_streams::net` receives all its messages with one entry (multishot), and not with one for each. It begins
    /// with the first `recv_from`, `recv` or peek and goes on by itself, and each message is copied from there. Faster if messages come in
    /// bursts, and slower for sockets that live only for a few. It keeps a slot of the ring and one more file descriptor for as long as the
    /// socket is there, but for [`stop_idle_multishot`](Self::stop_idle_multishot). The sockets of a ring share [`pool_buffers`](Self::pool_buffers) buffers for that, each with room for the longest message.
    /// Not used with [`sq_poll`](Self::sq_poll). Default: false.
    pub udp_recv_from_multishot: bool,
    /// How many messages may wait there for a task to take them, with [`udp_recv_from_multishot`](Self::udp_recv_from_multishot). Then the
    /// socket stops, and goes on once they were taken; meanwhile the kernel keeps what comes, as far as its own buffer reaches. A few more can come
    /// before it has stopped. At least one. Default: 128.
    pub udp_recv_from_ahead: u32,
    /// Whether a multishot entry of `gk_ring_streams` for which no task waits is stopped when an operation waits for a slot and none is free: that of
    /// a listener that nobody accepts from, of a `UdpSocket` that nobody receives from, or of a stream of a `Pool` between two chunks. Only as many
    /// are stopped as slots are missing. Nothing is lost by it: what came waits as before, and the next call starts the entry again, or does an
    /// ordinary operation while others still wait for a slot. Each time costs a cancel and a new entry, so a ring that often does this wants more
    /// [`completions`](Self::completions).
    ///
    /// If not, such an entry keeps its slot for as long as the socket is there, and with as many of them as there are slots everything else waits
    /// for good. Default: true.
    pub stop_idle_multishot: bool,
    /// Whether `net::send` always adds `MSG_NOSIGNAL`, so that a connection that is gone is the error `EPIPE` and not the signal
    /// `SIGPIPE`, which ends a process that does not handle it. Default: true, the safe choice. The kernel was seen to send no
    /// signal for io_uring either way (Linux 7.0): the setting then only says what it is asked.
    pub send_no_signal: bool,
    /// How long a scheduler waits before it asks the kernel again to cancel what it did not find, although it is in flight: the next entry
    /// of a chain can be about to begin. The first time it asks again at once. Until such a thing ends, no sleep is longer than this.
    /// `Duration::MAX`: only that once. Default: 10 ms.
    pub cancel_retry: Duration,
    /// How many bytes one read of `gk_ring_streams::read_file` asks for, and so how large its chunks are at most. At least one is used.
    /// Default: 128 KiB.
    pub file_chunk: u32,
    /// How many buffers a `gk_ring_streams::Pool` has at most: a power of two up to 32768. They are made when they are needed.
    /// Default: 1024.
    pub pool_buffers: u16,
    /// How many of them wait in the kernel for what comes, to begin with: each time it finds none, one more does. The kernel fills the one
    /// that waited longest, so too many are slower, as each message lands in memory that is in no cache. Default: 16.
    pub pool_ready: u16,
    /// How large each of these buffers is, and so how large a chunk is at most. At least one byte is used. Default: 16 KiB.
    pub pool_buffer_size: u32,
    /// How long a socket for messages of `gk_ring_streams::net` waits before it tries again to send to a peer without room that it is not
    /// connected to: only for a connected one the kernel tells when there is some. Default: 1 ms.
    pub send_retry: Duration,
    /// The finest time that timers tell apart, those of a ring and those of `gk_ring_timers::GlobalTimer`: each is late by up to that much,
    /// and never early. At least a nanosecond is used. Finer ones wake the thread more often. Default: 1 ms.
    pub timer_tick: Duration,
    /// Whether a scheduler keeps one slot of the ring for its timers: a timer of the kernel lies there and ends the sleep of the ring when
    /// the next one is due. So one operation fewer can be in flight. If not, or if the ring has only one slot, or with
    /// [`sq_poll`](Self::sq_poll), [`io_poll`](Self::io_poll) or another [`task_run`](Self::task_run) than [`TaskRun::Deferred`], each sleep of the
    /// ring is told how long it may last instead: timers work the same, and cost a little more while there are some. Default: true.
    pub timer_slot: bool,
    /// How a scheduler sleeps while there is nothing to do. Default: until one completion is there.
    pub wait: Wait,
    /// How long dropping a scheduler waits for the kernel to be done with what was cancelled. What it still uses then is leaked.
    /// `Duration::MAX`: as long as it takes. Default: 2 s.
    pub shutdown_wait: Duration,
    /// The longest single sleep of that wait, always in the kernel, where a completion ends it. After it, what the kernel did not take is
    /// tried again. Default: 10 ms.
    pub shutdown_poll: Duration,
}

impl Default for GkRingBuilder {
    fn default() -> Self {
        Self {
            entries: 1024,
            completions: 2048,
            task_run: TaskRun::Deferred,
            sq_poll: SqPoll::Off,
            io_poll: IoPoll::Off,
            register_ring_fd: true,
            submit_all: true,
            full_queue_submits: 8,
            open_close_on_exec: true,
            accept_close_on_exec: true,
            accept_multishot: false,
            accept_ahead: 128,
            udp_recv_from_multishot: false,
            udp_recv_from_ahead: 128,
            stop_idle_multishot: true,
            send_no_signal: true,
            cancel_retry: Duration::from_millis(10),
            file_chunk: 128 * 1024,
            pool_buffers: 1024,
            pool_ready: 16,
            pool_buffer_size: 16 * 1024,
            send_retry: Duration::from_millis(1),
            timer_tick: Duration::from_millis(1),
            timer_slot: true,
            wait: Wait::default(),
            shutdown_wait: Duration::from_secs(2),
            shutdown_poll: Duration::from_millis(10),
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
        sq_poll: SqPoll,
        io_poll: IoPoll,
        register_ring_fd: bool,
        submit_all: bool,
        full_queue_submits: u32,
        open_close_on_exec: bool,
        accept_close_on_exec: bool,
        accept_multishot: bool,
        accept_ahead: u32,
        udp_recv_from_multishot: bool,
        udp_recv_from_ahead: u32,
        stop_idle_multishot: bool,
        send_no_signal: bool,
        cancel_retry: Duration,
        file_chunk: u32,
        pool_buffers: u16,
        pool_ready: u16,
        pool_buffer_size: u32,
        send_retry: Duration,
        timer_tick: Duration,
        timer_slot: bool,
        wait: Wait,
        shutdown_wait: Duration,
        shutdown_poll: Duration,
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

/// Whether a thread of the kernel looks for entries in the submission queue (`IORING_SETUP_SQPOLL`), so that starting operations takes
/// no system call.
///
/// The thread uses a whole core while it looks, so it needs one that the thread of the ring does not run on. It can run where the thread
/// that builds the ring can: if that is pinned to one core, both share it and get almost nothing done, unless this pins it to another.
///
/// It is no gain by itself: the entries go to another core and the completions come back. Operations that cost the kernel next to
/// nothing take longer this way. Measure it with yours.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SqPoll {
    /// There is none: entries are handed over by a system call, many at a time.
    Off,
    /// There is one.
    On {
        /// After this long without entries it sleeps, and the next entries wake it with a system call. In milliseconds, rounded up, and
        /// at least one.
        idle: Duration,
    },
    /// There is one that runs only on one core.
    Pinned {
        /// As for [`On`](Self::On).
        idle: Duration,
        /// The number of the core. The kernel refuses to build the ring if there is none, or if it is not for this process.
        cpu: u32,
    },
}

/// Whether the kernel asks the device for completions (`IORING_SETUP_IOPOLL`), instead of waiting for its interrupt. A little less
/// latency for a whole core.
///
/// Such a ring can only read and write files opened with `O_DIRECT`, on a device with queues for it: for the driver `nvme` the
/// parameter `poll_queues` makes them. Another file ends with `EOPNOTSUPP`. Messages to other rings work too. Everything else, such as
/// to open a file, a timer or a socket, ends with `EINVAL`, and nothing can be cancelled.
///
/// Waiting for completions does not sleep, and does not look at a time limit: it returns when one is there, or earlier without one. With
/// [`SqPoll`] the thread of the kernel asks the device, and waiting is as usual.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoPoll {
    /// It waits for the interrupt.
    Off,
    /// It asks all the time.
    Spin,
    /// It sleeps for a part of the time that such operations took lately, and then asks (`IORING_SETUP_HYBRID_IOPOLL`).
    Hybrid,
}
