//! How many bytes a thread holds: for tests of memory over time. A test file that includes this has its allocator.
//!
//! Such a test does the same thing many times, and then three times as often: what its thread holds must not have grown. A list that keeps one
//! number for each time is found so, as is a slot that is never free again, since it keeps its operation.
#![allow(dead_code, reason = "each test file uses its own part")]

use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
};

// The file that includes this has `common` beside it.
use crate::common::Test;

thread_local! {
    /// The bytes this thread asked for and did not give back.
    static HELD: Cell<isize> = const { Cell::new(0) };
}

struct Counting;

fn count(bytes: isize) {
    // Not while the thread ends, when its count is gone.
    let _ = HELD.try_with(|held| held.set(held.get() + bytes));
}

// SAFETY: every call goes on to the allocator of the system, unchanged.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size() as isize);
        // SAFETY: the caller's promise.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        count(-(layout.size() as isize));
        // SAFETY: the caller's promise.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count(new_size as isize - layout.size() as isize);
        // SAFETY: the caller's promise.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// How often a test does its thing before it measures. Three times as often follow.
pub const ROUNDS: usize = 300;

/// By how many bytes what this thread holds grew over `3 * ROUNDS` times `cycle`, after `ROUNDS` times in which every list found its size.
pub fn growth(cycle: impl FnMut(usize) -> Test) -> Test<isize> {
    growth_over(ROUNDS, cycle)
}

/// The same with another number of times, for what takes long.
///
/// Something rare can happen for the first time only then, and a list that was never used gets its first memory, once. So what has grown is
/// counted again over as many times as there were so far: what leaks grows again, even a list that doubles.
pub fn growth_over(rounds: usize, mut cycle: impl FnMut(usize) -> Test) -> Test<isize> {
    for round in 0..rounds {
        cycle(round)?;
    }
    let before = HELD.get();
    for round in rounds..4 * rounds {
        cycle(round)?;
    }
    if HELD.get() == before {
        return Ok(0);
    }
    let before = HELD.get();
    for round in 4 * rounds..8 * rounds {
        cycle(round)?;
    }
    Ok(HELD.get() - before)
}
