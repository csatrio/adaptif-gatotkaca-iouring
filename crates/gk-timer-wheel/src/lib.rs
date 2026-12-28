//! A hashed timing wheel: it keeps many timers, and tells which are due. To register one, to move it and to take it back costs the same
//! however many there are.
//!
//! It is only the data. It has no thread, no lock and no clock, and wakes nobody: whoever drives it says what time it is, asks
//! [`Wheel::next`] how long nothing happens, and wakes what [`Wheel::advance`] hands out. So the same wheel serves a ring, which has it for
//! itself, and a thread that keeps the timers of many, behind a lock.
//!
//! ```
//! use std::{task::Waker, time::{Duration, Instant}};
//! use gk_timer_wheel::{Ticks, Wheel};
//!
//! let ticks = Ticks::new(Duration::from_millis(1));
//! let mut wheel = Wheel::new(ticks.now());
//! let timer = wheel.insert(ticks.at_or_after(Instant::now() + Duration::from_secs(5)), Waker::noop().clone());
//!
//! // Nothing is due, and nothing happens before `next`.
//! assert!(wheel.advance(ticks.now()).is_none() && wheel.next() > ticks.now());
//! drop(wheel.remove(timer));
//! ```
//!
//! Adapted from the time driver of `monoio-gatotkaca-zc`, which has it from Tokio (see `NOTICE`). The levels and how timers move down them
//! are the same. New is that the timers lie in one array and are linked by their numbers: there are no pointers and no `unsafe`, and who
//! waits needs not be pinned.

#![forbid(unsafe_code)]

mod ticks;
mod wheel;

pub use self::{
    ticks::Ticks,
    wheel::{Check, Key, NEVER, Wheel},
};
