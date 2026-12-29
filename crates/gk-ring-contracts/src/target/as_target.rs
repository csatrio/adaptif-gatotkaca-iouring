//! What has such a name.

use super::Target;

/// A file an operation can work on. The operation keeps the value until the kernel is done.
///
/// A type for registered files implements this, and every operation of this crate accepts it.
///
/// # Safety
/// What [`target`](Self::target) names must be open, and stay the same open file, while the value lives.
pub unsafe trait AsTarget: Unpin + 'static {
    /// The file.
    fn target(&self) -> Target;
}
