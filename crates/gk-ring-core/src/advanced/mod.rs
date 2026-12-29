//! The hooks for the advanced features of io_uring. A hook exists only if the kernel has its feature.
//!
//! They are the plumbing: ready-made entries and registrations, and two settings of the ring. What is built with them, such as a pool of buffers or a stream of
//! connections, is for crates on top. An entry goes to [`Handle::start_entries`], which says what its caller promises, or is what an
//! [`Operation`](crate::ring::Operation) returns.
//!
//! # Which hooks there are
//!
//! The kernel of the machine that builds decides, by its version: on Linux 6.13 there is no `send_vectored`, neither for the compiler
//! nor in an editor. For a program that will run elsewhere, set the environment variable `GK_RING_KERNEL` to the oldest kernel it has
//! to run on, such as `GK_RING_KERNEL=6.13`, or for a whole project in its `.cargo/config.toml`:
//!
//! ```toml
//! [env]
//! GK_RING_KERNEL = "6.13"
//! ```
//!
//! Nothing is checked again when the program runs. On a kernel older than the one it was built for, an entry ends with the kernel's own
//! error, mostly `EINVAL`.
//!
//! | Feature | Hooks | Linux |
//! |---|---|---|
//! | a thread of the kernel takes the entries: no system call to submit | `SqPoll`, for the setting `sq_poll` | 5.13 |
//! | asking the device for completions instead of waiting for its interrupt | `IoPoll`, for the setting `io_poll` | 5.1 |
//! | entering the kernel without looking up the ring's descriptor: on by default | `register_ring_fd`, `unregister_ring_fd` | 5.18 |
//! | chains | `chain`, `quiet_chain` | 5.3, 5.17 |
//! | a time limit for one entry | `with_timeout` | 5.5 |
//! | multishot: one entry, many completions | `poll_multi`, `accept_multi`, `recv_multi`, `recv_msg_multi`, `read_multi` | 5.13, 5.19, 6.0, 6.0, 6.7 |
//! | groups of buffers the kernel picks from | `register_buf_ring`; its memory from the kernel; used piece by piece | 5.19, 6.4, 6.12 |
//! | several of these buffers at once | `recv_bundle`, `recv_multi_bundle` | 6.10 |
//! | zero-copy sends | `send_zc`, `send_msg_zc` | 6.0, 6.1 |
//! | a send of several pieces | `send_vectored` | 6.17 |
//! | registered buffers | `register_buffers`, `read_fixed`, `write_fixed`, `send_zc_fixed`, `send_msg_zc_fixed` | 5.19, the last 6.15 |
//! | registered files | `register_files`, `accept_direct`, `accept_multi_direct`, `open_direct`, `close_direct` | 5.19 |
//! | slots of that table that the kernel picks | `let_kernel_pick` | 6.0 |
//! | messages to a ring | `InboxAddress`: from another ring, from any thread | 5.18, 6.13 |
//! | a timer that goes off again and again, and can be changed | `Alarm` | 6.4 |
//! | waiting for a futex | `futex_wait` | 6.7 |
//! | an option of a socket | `set_socket_option` | 6.7 |
//! | cancelling all that runs on a file | `cancel_file` | 5.19 |
//! | limits for the workers of the kernel | `max_workers` | 5.15 |

//!
//! # Polling
//!
//! `SqPoll` and `IoPoll` have to be known when the ring is built, so they are settings of
//! [`GkRingBuilder`](crate::ring::GkRingBuilder):
//!
//! ```
//! # #[cfg(kernel = "5.13")] {
//! use std::time::Duration;
//! use gk_ring_core::{advanced::SqPoll, ring::GkRingBuilder};
//!
//! let settings = GkRingBuilder::new().sq_poll(SqPoll::Pinned { idle: Duration::from_millis(50), cpu: 3 });
//! # assert_eq!(settings.entries, 1024);
//! # }
//! ```
//!
//! With `SqPoll` nothing says when the kernel has read an entry. What a hook says is read "when the entry is submitted" then has to stay
//! in place until its completion.

#![cfg_attr(not(kernel = "6.17"), allow(unused_imports, reason = "an older kernel has fewer hooks, which need less"))]

#[cfg(kernel = "5.18")]
mod address;
#[cfg(kernel = "6.4")]
mod alarm;
#[cfg(kernel = "5.15")]
mod register;

#[cfg(kernel = "5.18")]
pub use self::address::InboxAddress;
#[cfg(kernel = "6.4")]
pub use self::alarm::Alarm;
#[cfg(kernel = "5.15")]
pub use self::register::*;
#[cfg(kernel = "5.1")]
pub use gk_ring_contracts::builder::IoPoll;
#[cfg(kernel = "5.13")]
pub use gk_ring_contracts::builder::SqPoll;

use io_uring::{
    cqueue, opcode,
    squeue::{Entry, Flags},
    types,
};

#[cfg(kernel = "5.19")]
use crate::with_safety;
use crate::{
    ring::{Completion, Handle, Target},
    with_target,
};

/// Set `flags` on every entry but the last.
#[cfg(kernel = "5.3")]
fn linked<const N: usize>(entries: [Entry; N], flags: Flags) -> [Entry; N] {
    let mut number = 0;
    entries.map(|entry| {
        number += 1;
        if number < N { entry.flags(flags) } else { entry }
    })
}

/// A chain: each entry starts when the one before it succeeded. After one that fails or is short, the rest ends with `ECANCELED`. Each
/// has its completion: start it with [`Ends::Each`](crate::ring::Ends::Each).
#[cfg(kernel = "5.3")]
pub fn chain<const N: usize>(entries: [Entry; N]) -> [Entry; N] {
    linked(entries, Flags::IO_LINK)
}

/// A chain with one completion: that of the last entry, or of the first that fails. Start it with
/// [`Ends::Once`](crate::ring::Ends::Once). No entry may be a multishot or a zero-copy one.
///
/// A send in front needs `MSG_WAITALL`: otherwise one that sent only a part counts as a success, and nothing tells of it.
#[cfg(kernel = "5.17")]
pub fn quiet_chain<const N: usize>(entries: [Entry; N]) -> [Entry; N] {
    linked(entries, Flags::IO_LINK | Flags::SKIP_SUCCESS)
}

/// `entry` with a time limit. When it is over, the entry ends with `ECANCELED` and the limit with `ETIME`; otherwise the limit
/// ends with `ECANCELED`. Both have a completion: start them with [`Ends::Each`](crate::ring::Ends::Each).
///
/// The kernel reads `limit` when the entries are submitted.
#[cfg(kernel = "5.5")]
pub fn with_timeout(entry: Entry, limit: *const types::Timespec) -> [Entry; 2] {
    linked([entry, opcode::LinkTimeout::new(limit).build()], Flags::IO_LINK)
}

/// Tell each time one of `events` (`POLL*` flags) happens on `file`, until it is cancelled. The result is the events.
#[cfg(kernel = "5.13")]
pub fn poll_multi(file: Target, events: u32) -> Entry {
    with_target!(file, |fd| opcode::PollAdd::new(fd, events).multi(true).build())
}

/// Accept connections until it is cancelled or fails. Each result is a new file descriptor, which the owner has to close. `flags` are
/// `SOCK_*` flags; `SOCK_CLOEXEC` is added unless the setting
/// [`accept_close_on_exec`](crate::ring::GkRingBuilder#structfield.accept_close_on_exec) is off.
#[cfg(kernel = "5.19")]
pub fn accept_multi(ring: &Handle, listener: Target, flags: i32) -> Entry {
    let flags = with_safety(flags, libc::SOCK_CLOEXEC, ring.settings().accept_close_on_exec);
    with_target!(listener, |fd| opcode::AcceptMulti::new(fd).flags(flags).build())
}

/// Accept connections right into the table of registered files, until it is cancelled or fails. Each result is the slot, which the
/// kernel picks. `flags` are `SOCK_*` flags, without `SOCK_CLOEXEC`: there is no file descriptor.
#[cfg(kernel = "5.19")]
pub fn accept_multi_direct(listener: Target, flags: i32) -> Entry {
    with_target!(listener, |fd| opcode::AcceptMulti::new(fd).allocate_file_index(true).flags(flags).build())
}

/// Accept one connection right into `slot` of the table of registered files, or into one the kernel picks, which is then the result.
/// `flags` as for `accept_multi_direct`.
#[cfg(kernel = "5.19")]
pub fn accept_direct(listener: Target, slot: types::DestinationSlot, flags: i32) -> Entry {
    let nowhere = std::ptr::null_mut();
    with_target!(listener, |fd| opcode::Accept::new(fd, nowhere, nowhere.cast()).file_index(Some(slot)).flags(flags).build())
}

/// Open a file right into `slot` of the table of registered files, or into one the kernel picks, which is then the result. `path` ends
/// with a NUL and starts at the working directory; `flags` are `O_*` flags, without `O_CLOEXEC`: there is no file descriptor.
///
/// The kernel reads `path` when the entry is submitted.
#[cfg(kernel = "5.19")]
pub fn open_direct(path: *const libc::c_char, slot: types::DestinationSlot, flags: i32, mode: libc::mode_t) -> Entry {
    opcode::OpenAt::new(types::Fd(libc::AT_FDCWD), path).file_index(Some(slot)).flags(flags).mode(mode).build()
}

/// Close the file in `slot` of the table of registered files.
#[cfg(kernel = "5.19")]
pub fn close_direct(slot: u32) -> Entry {
    opcode::Close::new(types::Fixed(slot)).build()
}

/// Receive until the stream ends, it is cancelled or no buffer is left (`ENOBUFS`), each time into a buffer that the kernel picks from
/// `group`: [`cqueue::buffer_select`] of the flags names it. `flags` are `MSG_*` flags.
///
/// On a Unix stream the kernel can miss the end, if it comes right behind the last bytes: then nothing more is told, although a receive would
/// return 0 (Linux 7.0, `docs/GOTCHAS.md`). It happens after 33 completions of the entry that said there is more
/// ([`cqueue::sock_nonempty`]), over its whole life. So count those, and after 32 cancel the entry at the next completion that does not say it,
/// and start another: `Pool` of `gk-ring-streams` does. With `SqPoll` the end was missed too, and whether this helps there is not known.
#[cfg(kernel = "6.0")]
pub fn recv_multi(socket: Target, group: u16, flags: i32) -> Entry {
    with_target!(socket, |fd| opcode::RecvMulti::new(fd, group).flags(flags).build())
}

/// Receive messages with what comes beside them, each into a buffer that the kernel picks from `group`, as for `recv_multi`.
///
/// In the buffer are, one after the other: an `io_uring_recvmsg_out`, the address of the sender in a field of `msg_namelen` bytes, control
/// data in one of `msg_controllen`, and the message. [`types::RecvMsgOut::parse`] reads that, and [`Address::from_bytes`](crate::net::Address::from_bytes)
/// the address. Nothing else of `message` is used, and it names no memory. A buffer without room for the first three ends the entry with `EFAULT`.
///
/// An empty message ends the entry too, and its completion counts what is before it: so it is told from an end, and another entry goes on.
///
/// The kernel reads `message` when the entry is submitted.
#[cfg(kernel = "6.0")]
pub fn recv_msg_multi(socket: Target, message: *const libc::msghdr, group: u16, flags: i32) -> Entry {
    with_target!(socket, |fd| opcode::RecvMsgMulti::new(fd, message, group).flags(flags as u32).build())
}

/// Read from `file`, from its own position on, until it ends, it is cancelled or no buffer is left (`ENOBUFS`), each time into a buffer that
/// the kernel picks from `group`, as for `recv_multi`.
///
/// Only for files that can be waited for: pipes, terminals, sockets. A file with an end, such as one on a disk, ends it with `EBADFD`.
#[cfg(kernel = "6.7")]
pub fn read_multi(file: Target, group: u16) -> Entry {
    with_target!(file, |fd| opcode::ReadMulti::new(fd, 0, group).offset(u64::MAX).build())
}

/// As `recv_multi`, but one completion can fill several buffers: the one it names and those that follow it in the ring of the group.
#[cfg(kernel = "6.10")]
pub fn recv_multi_bundle(socket: Target, group: u16, flags: i32) -> Entry {
    with_target!(socket, |fd| opcode::RecvMultiBundle::new(fd, group).flags(flags).build())
}

/// Receive once into one or more buffers of `group`, as `recv_multi_bundle` does.
#[cfg(kernel = "6.10")]
pub fn recv_bundle(socket: Target, group: u16, flags: i32) -> Entry {
    with_target!(socket, |fd| opcode::RecvBundle::new(fd, group).flags(flags).build())
}

/// The flags of a send, with `MSG_NOSIGNAL` as the settings want it.
#[cfg(kernel = "6.0")]
fn send_flags(ring: &Handle, flags: i32) -> i32 {
    with_safety(flags, libc::MSG_NOSIGNAL, ring.settings().send_no_signal)
}

/// Have the kernel tell whether it copied the bytes after all (`IORING_SEND_ZC_REPORT_USAGE`), where it can: a constant of the kernel
/// that `io-uring` does not have.
#[cfg(kernel = "6.0")]
const REPORT_USAGE: u16 = if cfg!(kernel = "6.2") { 1 << 3 } else { 0 };

/// Send from where the bytes are. The first completion has the result, and the bytes are free with the last, the notification: see
/// `was_copied`. If the send fails there can be only one. `flags` are `MSG_*` flags; `MSG_NOSIGNAL` is added unless the setting
/// [`send_no_signal`](crate::ring::GkRingBuilder#structfield.send_no_signal) is off.
///
/// The pages count as locked memory of the user (`RLIMIT_MEMLOCK`) until then: a long send can fail with `ENOMEM`.
#[cfg(kernel = "6.0")]
pub fn send_zc(ring: &Handle, socket: Target, bytes: *const u8, len: u32, flags: i32) -> Entry {
    let flags = send_flags(ring, flags);
    with_target!(socket, |fd| opcode::SendZc::new(fd, bytes, len).flags(flags).zc_flags(REPORT_USAGE).build())
}

/// As `send_zc`, with bytes that lie in the registered buffer `slot`, which spares the kernel to look up their pages.
#[cfg(kernel = "6.0")]
pub fn send_zc_fixed(ring: &Handle, socket: Target, slot: u16, bytes: *const u8, len: u32, flags: i32) -> Entry {
    let flags = send_flags(ring, flags);
    with_target!(socket, |fd| opcode::SendZc::new(fd, bytes, len).buf_index(Some(slot)).flags(flags).zc_flags(REPORT_USAGE).build())
}

/// As `send_zc`, for the pieces, the address and the control data of `message`, all of which stay in place until the last completion.
#[cfg(kernel = "6.1")]
pub fn send_msg_zc(ring: &Handle, socket: Target, message: *const libc::msghdr, flags: i32) -> Entry {
    let flags = send_flags(ring, flags) as u32;
    with_target!(socket, |fd| opcode::SendMsgZc::new(fd, message).flags(flags).ioprio(REPORT_USAGE).build())
}

/// As `send_msg_zc`, with pieces that all lie in the registered buffer `slot`.
#[cfg(kernel = "6.15")]
pub fn send_msg_zc_fixed(ring: &Handle, socket: Target, slot: u16, message: *const libc::msghdr, flags: i32) -> Entry {
    let flags = send_flags(ring, flags) as u32;
    with_target!(socket, |fd| opcode::SendMsgZc::new(fd, message).buf_index(Some(slot)).flags(flags).ioprio(REPORT_USAGE).build())
}

/// Whether `completion` is the notification of a zero-copy send that says that the kernel copied the bytes after all, as it does on
/// the loopback device. A send to a peer for which that is so is cheaper without zero-copy.
#[cfg(kernel = "6.2")]
pub fn was_copied(completion: &Completion) -> bool {
    /// `IORING_NOTIF_USAGE_ZC_COPIED`.
    const COPIED: i32 = i32::MIN;
    cqueue::notif(completion.flags) && completion.res == COPIED
}

/// Send `count` pieces, one after the other, like `writev(2)` with `MSG_*` flags. `MSG_NOSIGNAL` is added as for `send_zc`.
#[cfg(kernel = "6.17")]
pub fn send_vectored(ring: &Handle, socket: Target, pieces: *const libc::iovec, count: u32, flags: i32) -> Entry {
    /// `IORING_SEND_VECTORIZED`, which `io-uring` does not have.
    const VECTORIZED: u16 = 1 << 5;
    let flags = send_flags(ring, flags);
    with_target!(socket, |fd| opcode::Send::new(fd, pieces.cast(), count).ioprio(VECTORIZED).flags(flags).build())
}

/// Read at `offset` into memory that lies in the registered buffer `slot`. The offset `u64::MAX` is the position of the file.
#[cfg(kernel = "5.19")]
pub fn read_fixed(file: Target, slot: u16, to: *mut u8, len: u32, offset: u64) -> Entry {
    with_target!(file, |fd| opcode::ReadFixed::new(fd, to, len, slot).offset(offset).build())
}

/// Write bytes that lie in the registered buffer `slot` at `offset`. The offset `u64::MAX` is the position of the file.
#[cfg(kernel = "5.19")]
pub fn write_fixed(file: Target, slot: u16, from: *const u8, len: u32, offset: u64) -> Entry {
    with_target!(file, |fd| opcode::WriteFixed::new(fd, from, len, slot).offset(offset).build())
}

/// Cancel everything that this ring has in flight on `file`, whoever started it. The result is how many there were.
#[cfg(kernel = "5.19")]
pub fn cancel_file(file: Target) -> Entry {
    with_target!(file, |fd| opcode::AsyncCancel2::new(types::CancelBuilder::fd(fd).all()).build())
}

/// Wait until `word` is woken (`FUTEX_WAKE`), or end with `EAGAIN` if it does not hold `value` to begin with. So another thread can
/// wake a sleeping ring. `flags` are `FUTEX2_*` flags without the size: 128, `FUTEX2_PRIVATE`, if only this process uses the word.
#[cfg(kernel = "6.7")]
pub fn futex_wait(word: *const u32, value: u32, flags: u32) -> Entry {
    /// `FUTEX2_SIZE_U32`: what `word` is.
    const SIZE_U32: u32 = 2;
    /// `FUTEX_BITSET_MATCH_ANY`: an ordinary wake has all bits, so that another mask would only shut some out.
    const ANY: u64 = 0xffff_ffff;
    opcode::FutexWait::new(word, value.into(), ANY, flags | SIZE_U32).build()
}

/// Set an option, like `setsockopt(2)`: also for a socket in the table of registered files, which that call cannot reach.
#[cfg(kernel = "6.7")]
pub fn set_socket_option(socket: Target, level: u32, name: u32, value: *const libc::c_void, len: u32) -> Entry {
    with_target!(socket, |fd| opcode::SetSockOpt::new(fd, level, name, value, len).build())
}
