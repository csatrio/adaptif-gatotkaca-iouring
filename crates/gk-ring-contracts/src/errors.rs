//! Every error the crates make themselves, as constants. Only what is known when it happens is made elsewhere: the errno the
//! kernel answers.

use std::{error, fmt, io};

// The numbers of Linux, as this crate has no `libc`. `gk-ring-core` does not build where they are others.
/// The errno of [`RingError::QueueFull`].
pub const EBUSY: i32 = 16;
/// The errno of [`RingError::AddressFamily`].
pub const EAFNOSUPPORT: i32 = 97;

/// Why a ring refuses something. Plain data: to make one, copy it and compare it costs nothing.
///
/// Callers get it as an [`io::Error`], which is a constant too, for whatever a running program can meet: neither allocates. The
/// text of such an error is that of its kind, as an [`io::Error`] with a text of its own needs the heap. What only
/// building a ring can meet keeps its text.
///
/// An errno of the kernel has a [`raw_os_error`](io::Error::raw_os_error). These have none, except
/// [`QueueFull`](Self::QueueFull) and [`AddressFamily`](Self::AddressFamily).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RingError {
    /// The ring is closed or shuts down. The kind `NotConnected`.
    Closed,
    /// The submission queue has no room, also after the scheduler was asked for it. The errno `EBUSY`.
    QueueFull,
    /// As much is in flight as the setting `max_in_flight` allows. The kind `OutOfMemory`.
    TooManyInFlight,
    /// An argument that cannot be right; the function called says which ones are. The kind `InvalidInput`.
    InvalidArgument,
    /// An address of a family that the crates do not know. The errno `EAFNOSUPPORT`.
    AddressFamily,
    /// The setting `max_in_flight` is out of its range. The kind `InvalidInput`, with a text.
    InvalidMaxInFlight,
    /// The kernel lacks something a ring needs. The kind `Unsupported`, with a text.
    KernelTooOld,
}

impl fmt::Display for RingError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Closed => "the io_uring ring is closed",
            Self::QueueFull => "the submission queue is full",
            Self::TooManyInFlight => "too much is in flight on the io_uring ring",
            Self::InvalidArgument => "an argument is invalid",
            Self::AddressFamily => "the address family is not supported",
            Self::InvalidMaxInFlight => "max_in_flight must be between 1 and 2^24",
            Self::KernelTooOld => "this kernel's io_uring is too old: Linux 6.13 or newer is needed",
        })
    }
}

impl error::Error for RingError {}

impl From<RingError> for io::Error {
    #[inline]
    fn from(error: RingError) -> Self {
        match error {
            RingError::Closed => io::ErrorKind::NotConnected.into(),
            RingError::QueueFull => Self::from_raw_os_error(EBUSY),
            RingError::TooManyInFlight => io::ErrorKind::OutOfMemory.into(),
            RingError::InvalidArgument => io::ErrorKind::InvalidInput.into(),
            RingError::AddressFamily => Self::from_raw_os_error(EAFNOSUPPORT),
            RingError::InvalidMaxInFlight => with_text(io::ErrorKind::InvalidInput, error),
            RingError::KernelTooOld => with_text(io::ErrorKind::Unsupported, error),
        }
    }
}

/// An error with a text, on the heap.
#[cold]
fn with_text(kind: io::ErrorKind, error: RingError) -> io::Error {
    io::Error::new(kind, error)
}

#[cfg(test)]
mod tests {
    use std::io::ErrorKind::{InvalidInput, NotConnected, OutOfMemory, ResourceBusy, Unsupported};

    use super::*;

    #[test]
    fn only_what_building_a_ring_meets_is_on_the_heap() {
        for (error, kind, errno, on_the_heap) in [
            (RingError::Closed, NotConnected, None, false),
            (RingError::QueueFull, ResourceBusy, Some(EBUSY), false),
            (RingError::TooManyInFlight, OutOfMemory, None, false),
            (RingError::InvalidArgument, InvalidInput, None, false),
            (RingError::AddressFamily, io::Error::from_raw_os_error(EAFNOSUPPORT).kind(), Some(EAFNOSUPPORT), false),
            (RingError::InvalidMaxInFlight, InvalidInput, None, true),
            (RingError::KernelTooOld, Unsupported, None, true),
        ] {
            let made = io::Error::from(error);
            assert_eq!((made.kind(), made.raw_os_error(), made.get_ref().is_some()), (kind, errno, on_the_heap), "{error:?}");
            assert_eq!(made.to_string() == error.to_string(), on_the_heap, "its own text");
        }
    }
}
