//! The ring, and the hooks that operations and advanced features plug into.
//!
//! | To add | Use |
//! |---|---|
//! | an operation with one entry and one result | [`Operation`], [`Handle::start`] |
//! | multishot operations, zero-copy sends, linked chains | [`Completions`](gatotkaca_iouring_contracts::completion::Completions), [`Handle::start_entries`] |
//! | registered buffers and files, buffer rings | [`Handle::with_submitter`], [`AsTarget`](gatotkaca_iouring_contracts::target::AsTarget) |
//! | messages from other rings | [`Handle::open_inbox`] |
//! | entries that come and go in one slot, which is kept for them | [`Handle::start_for_inbox`] |
//! | the same with ready-made entries, there only if the kernel has the feature | [`advanced`](crate::advanced) |
//! | a scheduler: when to enter, try again, wait and do the work of completions | [`WorkQueue`](gatotkaca_iouring_contracts::work::WorkQueue), the methods of [`Ring`] |
//!
//! A [`Handle`] makes the timers of its ring, [`RingTimer`], through the trait `Timers` of `adaptif-gatotkaca-timers`.

mod aside;
mod driver;
mod fd;
mod handle;
mod op;
mod shared;
mod slots;
mod timer;
mod uring;

#[cfg(any(feature = "fs", feature = "net"))]
pub(crate) use self::fd::opened;
pub use self::{
    aside::WhileAside,
    driver::Ring,
    fd::{Close, SharedFd},
    handle::Handle,
    op::{Op, Operation},
    slots::Token,
    timer::RingTimer,
};
