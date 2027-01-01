//! What a test returns, and how it fails.

use std::{fmt, panic::Location, thread::JoinHandle};

/// What a test returns, and a step of one that can fail.
pub type Test<T = ()> = Result<T, Failure>;

/// Why a test failed, and on which line: a `?` on any error makes one, and notes where it stands.
pub struct Failure(pub(super) String);

impl Failure {
    /// For a value that is not there: `option.ok_or_else(|| Failure::missing("a buffer"))?`.
    #[track_caller]
    pub fn missing(what: &str) -> Self {
        Self(format!("{}: {what} is missing", Location::caller()))
    }
}

impl<E: std::error::Error> From<E> for Failure {
    #[track_caller]
    fn from(error: E) -> Self {
        Self(format!("{}: {error:?}", Location::caller()))
    }
}

/// How the test harness shows it.
impl fmt::Debug for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Wait for a thread. A panic in it is a failure here, on the line of the caller.
#[track_caller]
pub fn join<T>(thread: JoinHandle<T>) -> Test<T> {
    let place = Location::caller();
    thread.join().map_err(|_| Failure(format!("{place}: the thread panicked")))
}
