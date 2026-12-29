//! The interfaces between the gk-ring crates: traits, and the plain data that goes through them. Only the standard library.
//!
//! - [`buf`]: the buffers an operation can own.
//! - [`target`]: how an operation names its file.
//! - [`completion`]: what the kernel answered, and who is told.
//! - [`work`]: what completions leave to do, and where the ring puts it.
//! - [`timer`]: waiting for a time, and who keeps the timers.
//! - [`socket`]: the options of a socket.
//! - [`errors`]: why a ring refuses something.
//! - [`builder`]: every setting of a ring and of what drives it.

pub mod buf;
pub mod builder;
pub mod completion;
pub mod errors;
pub mod socket;
pub mod target;
pub mod timer;
pub mod work;
