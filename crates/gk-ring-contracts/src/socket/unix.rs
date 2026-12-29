//! Options of Unix sockets.

use super::{options::options, sys::SOL_SOCKET, value::flag};

/// PowerPC has a number of its own for this one. The others here are the same everywhere but on MIPS and SPARC.
const PASSCRED: std::ffi::c_int = if cfg!(any(target_arch = "powerpc", target_arch = "powerpc64")) { 20 } else { 16 };

options! {
    /// Tell the process, user and group of the sender with what comes, in the control data (`recvmsg(2)`). A socket without a name gets one when it
    /// connects or sends.
    passcred(on: bool) => SOL_SOCKET, SO_PASSCRED = PASSCRED, flag(on);
    /// Tell a descriptor of the process of the sender (`pidfd`) with what comes, in the control data.
    passpidfd(on: bool) => SOL_SOCKET, SO_PASSPIDFD = 76, flag(on);
}
