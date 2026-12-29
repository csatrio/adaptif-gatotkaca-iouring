//! How long to sleep.

use std::time::Duration;

/// How to wait for completions.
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
