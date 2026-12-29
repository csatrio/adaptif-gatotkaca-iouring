//! The list, and setting it.

use std::{
    error,
    ffi::c_int,
    fmt, io,
    os::fd::{AsFd, AsRawFd},
};

use super::{
    sys,
    value::{Value, int},
};
use crate::errors::RingError;

/// Options for sockets: see the [module](super). Each method adds one, and [`apply`](Self::apply) sets them all, in the order they were named.
///
/// What is not named stays as the kernel has it. If one is named twice, both are set, so the later one holds.
///
/// A value that cannot be right, such as a number beyond `i32::MAX` or a name that is too long, is refused by `apply` with the kind
/// `InvalidInput`. Whether the kernel takes any other is for the kernel to say. A time is rounded up to the unit of its option, and one that is too long
/// is the longest there is.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[must_use = "it does nothing until it is applied to a socket"]
pub struct SocketOptions {
    list: Vec<SocketOption>,
}

/// One option with its value, as the kernel takes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SocketOption {
    name: &'static str,
    level: c_int,
    number: c_int,
    value: Value,
}

impl SocketOptions {
    /// No option.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether it changes nothing.
    pub fn is_empty(&self) -> bool {
        self.list.is_empty()
    }

    /// An option that has no method here and whose value is an `int`: `level` and `number` as for `setsockopt(2)`. It is called `other` in an error.
    pub fn other(self, level: c_int, number: c_int, value: c_int) -> Self {
        self.with("other", level, number, int(value))
    }

    pub(super) fn with(mut self, name: &'static str, level: c_int, number: c_int, value: Value) -> Self {
        self.list.push(SocketOption { name, level, number, value });
        self
    }

    /// Set them on `socket`. At the first that is refused it ends: those before it are set then, and those behind it are not.
    pub fn apply(&self, socket: &impl AsFd) -> Result<(), Refused> {
        let fd = socket.as_fd().as_raw_fd();
        for SocketOption { name, level, number, value } in &self.list {
            let set = match value {
                Value::Bytes { bytes, len } => sys::set(fd, *level, *number, &bytes[..usize::from(*len)]),
                Value::Invalid => Err(RingError::InvalidArgument.into()),
            };
            set.map_err(|error| Refused { option: name, error })?;
        }
        Ok(())
    }
}

/// An option was not set. It turns into the [`io::Error`] of the kernel, which does not say which option it was.
#[derive(Debug)]
pub struct Refused {
    option: &'static str,
    error: io::Error,
}

impl Refused {
    /// The name of the option in C, such as `TCP_NODELAY`.
    pub fn option(&self) -> &'static str {
        self.option
    }
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the option {} was refused: {}", self.option, self.error)
    }
}

impl error::Error for Refused {
    // OPTION: the trait of the standard library wants it.
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        Some(&self.error)
    }
}

impl From<Refused> for io::Error {
    fn from(refused: Refused) -> Self {
        refused.error
    }
}

/// The methods of [`SocketOptions`]: each with the level, the name and the number of its option, and how its value is written.
macro_rules! options {
    ($(
        $(#[$note:meta])*
        $method:ident($($value:ident: $ty:ty),+) => $level:expr, $name:ident = $number:expr, $bytes:expr;
    )*) => {
        impl $crate::socket::SocketOptions {$(
            $(#[$note])*
            #[doc = concat!("\n\nThe option `", stringify!($name), "`.")]
            pub fn $method(self, $($value: $ty),+) -> Self {
                self.with(stringify!($name), $level, $number, $bytes)
            }
        )*}
    };
}
pub(super) use options;
