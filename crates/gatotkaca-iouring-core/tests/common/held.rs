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
/// A count is taken at one moment, and that moment is not always quiet. Seen, with the allocation traced (`docs/GOTCHAS.md`): a cancel that
/// the kernel did not find, because its target was just ending, waits in the scheduler to be asked for once more in the next round. A test
/// stops driving the ring as soon as its operation has ended, so the list of that one id, 32 bytes, is there at one count and gone at the
/// next: 32 bytes less, or more if it is the later count that meets it. Something rare can also happen for the first time only then, so that
/// a list that was never used gets its first memory, once. So what has changed is counted again, each time over as many times as there were
/// so far, and it is growth only if it grew every time: what leaks grows again, even a list that doubles. Less is never a leak.
pub fn growth_over(rounds: usize, mut cycle: impl FnMut(usize) -> Test) -> Test<isize> {
    for round in 0..rounds {
        cycle(round)?;
    }
    let mut grown = 0;
    for window in [rounds..4 * rounds, 4 * rounds..8 * rounds, 8 * rounds..16 * rounds] {
        let before = HELD.get();
        for round in window {
            cycle(round)?;
        }
        grown = HELD.get() - before;
        if grown <= 0 {
            return Ok(0);
        }
    }
    Ok(grown)
}
