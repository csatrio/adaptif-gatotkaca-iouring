//! Asking the device for completions.

/// Whether the kernel asks the device for completions (`IORING_SETUP_IOPOLL`), instead of waiting for its interrupt. A little less
/// latency for a whole core.
///
/// Such a ring can only read and write files opened with `O_DIRECT`, on a device with queues for it: for the driver `nvme` the
/// parameter `poll_queues` makes them. Another file ends with `EOPNOTSUPP`. Messages to other rings work too. Everything else, such as
/// to open a file, a timer or a socket, ends with `EINVAL`, and nothing can be cancelled.
///
/// Waiting for completions does not sleep, and does not look at a time limit: it returns when one is there, or earlier without one. With
/// [`SqPoll`](super::SqPoll) the thread of the kernel asks the device, and waiting is as usual.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoPoll {
    /// It waits for the interrupt.
    Off,
    /// It asks all the time.
    Spin,
    /// It sleeps for a part of the time that such operations took lately, and then asks (`IORING_SETUP_HYBRID_IOPOLL`).
    Hybrid,
}
