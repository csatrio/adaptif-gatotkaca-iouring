//! The smallest executor that can drive a ring, and operations for the tests.
#![allow(dead_code, unused_imports, reason = "each test file uses its own part")]

mod executor;
mod failure;
mod ops;
mod util;

pub use self::{
    executor::{Flag, block_on, gives_up, on_clone, on_ring, poll_once},
    failure::{Failure, Test, join},
    ops::{Hour, Log, Lost, Message, Nop, Read, Tracked, Write, after_the_end},
    util::{errno, kind, pipe, tcp_pair},
};
