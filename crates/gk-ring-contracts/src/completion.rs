//! What the kernel answered, and who is told.

use std::io;

/// The flag of a completion that more completions of the same entry follow (`IORING_CQE_F_MORE`).
pub const F_MORE: u32 = 1 << 1;

/// Whether more completions of the same entry follow one with these flags.
#[inline]
pub fn more(flags: u32) -> bool {
    flags & F_MORE != 0
}

/// One completion, as the kernel posted it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Completion {
    /// The result: a negative errno, or a value that depends on the operation.
    pub res: i32,
    /// The `IORING_CQE_F_*` flags.
    pub flags: u32,
    /// Which of the entries started together it is from, counted from 0.
    pub entry: u8,
    /// Whether the kernel is done with all of them. Nothing follows, and the owner is let go.
    pub last: bool,
}

impl Completion {
    /// The result as Rust knows it.
    pub fn result(&self) -> io::Result<u32> {
        to_result(self.res)
    }

    /// Whether more completions of the same entry follow.
    pub fn more(&self) -> bool {
        more(self.flags)
    }
}

/// The result of a completion as Rust knows it: a negative one is an errno.
#[inline]
pub fn to_result(res: i32) -> io::Result<u32> {
    u32::try_from(res).map_err(|_| io::Error::from_raw_os_error(res.wrapping_neg()))
}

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
