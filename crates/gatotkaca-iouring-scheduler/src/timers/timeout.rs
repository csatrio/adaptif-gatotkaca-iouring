//! A limit of time around a future: [`timeout`], [`timeout_at`] and the [`Timeout`] future.

use std::{
    fmt,
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll, ready},
    time::Duration,
};

use adaptif_gatotkaca_timers::contracts::{Deadline, Timers};
use gatotkaca_iouring_contracts::errors::RingError;

use super::sleep::{Sleep, sleep_until};

/// Run `future`, but not for longer than `limit`, from now on. See [`timeout_at`].
pub fn timeout<T: Timers, F: Future>(timers: &T, limit: Duration, future: F) -> Timeout<T, F> {
    timeout_at(timers, Deadline::after(limit), future)
}

/// Run `future`, but not beyond `end`. Then the result is an error of the kind `TimedOut`, and `future` is dropped with this one.
///
/// So what it was doing is lost: of an operation of a ring that is the buffer, and what was received or accepted just then. A socket of
/// `gatotkaca_iouring_streams::net` has `set_read_timeout` and `set_write_timeout`, which lose nothing.
pub fn timeout_at<T: Timers, F: Future>(timers: &T, end: impl Into<Deadline>, future: F) -> Timeout<T, F> {
    Timeout { sleep: sleep_until(timers, end), future }
}

/// A future with a limit of time, from [`timeout`].
#[must_use = "it runs only while it is polled"]
pub struct Timeout<T: Timers, F> {
    sleep: Sleep<T>,
    future: F,
}

impl<T: Timers, F: Future> Future for Timeout<T, F> {
    type Output = io::Result<F::Output>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // SAFETY: neither field is moved: each is pinned again at once, and dropped where it is, as there is no `Drop` of this type.
        let (sleep, future) = unsafe {
            let this = self.get_unchecked_mut();
            (Pin::new_unchecked(&mut this.sleep), Pin::new_unchecked(&mut this.future))
        };
        // The future first: what is done counts, also if the time is over as well.
        if let Poll::Ready(output) = future.poll(cx) {
            return Poll::Ready(Ok(output));
        }
        ready!(sleep.poll(cx))?;
        Poll::Ready(Err(RingError::TimedOut.into()))
    }
}

impl<T: Timers, F> fmt::Debug for Timeout<T, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Timeout").field("deadline", &self.sleep.deadline()).finish_non_exhaustive()
    }
}
