//! A result together with the buffer that comes back with it.

use std::io;

/// A result and the buffer the operation used, which comes back in every case.
pub type BufResult<T, B> = (io::Result<T>, B);
