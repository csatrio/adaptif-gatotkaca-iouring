//! Who is told, and when the last completion is the last.

use super::Completion;

/// Receives every completion of the entries it owns, in the order the kernel posted them.
///
/// The ring keeps the owner until the last completion, so memory the entries point to can live in it. It is called while the
/// ring's state is free: it may start and cancel operations and wake tasks.
pub trait Completions: 'static {
    /// A completion arrived.
    fn completed(&self, completion: Completion);

    /// The ring was closed before the last completion, or while an inbox was open: nothing arrives any more. Wake who waits for it, so that it
    /// finds out. Does nothing unless implemented.
    ///
    /// The kernel may still use what the entries point to: an owner of entries in flight is never freed, whatever it does here. Starting
    /// something on the ring is an error from now on. Called from the work that `Ring::close` of `gatotkaca-iouring-core` leaves
    /// ([`Work::Close`](crate::work::Work::Close)), so only if somebody does that work, as a scheduler does.
    fn closed(&self) {}
}

/// When entries that were started together are done.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ends {
    /// Each entry has a last completion of its own. The normal case.
    Each,
    /// Exactly one entry posts a last completion. For a linked chain in which every entry but the last carries
    /// `CQE_SKIP_SUCCESS`: the last one completes, or the first that failed.
    Once,
}
