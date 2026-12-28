//! The interfaces between the gk-ring crates: traits, and the plain data that goes through them. Only the standard library.
//!
//! - [`buf`]: the buffers an operation can own.
//! - [`target`]: how an operation names its file.
//! - [`completion`]: what the kernel answered, and who is told.
//! - [`work`]: what completions leave to do, and where the ring puts it.

pub mod buf;
pub mod completion;
pub mod target;
pub mod work;
