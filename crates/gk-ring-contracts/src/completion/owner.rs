//! Who is told, and when the last completion is the last.

use super::Completion;

/// Receives every completion of the entries it owns, in the order the kernel posted them.
///
/// The ring keeps the owner until the last completion, so memory the entries point to can live in it. It is called while the
/// ring's state is free: it may start and cancel operations and wake tasks.
pub trait Completions: 'static {
    /// A completion arrived.
    fn completed(&self, completion: Completion);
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
