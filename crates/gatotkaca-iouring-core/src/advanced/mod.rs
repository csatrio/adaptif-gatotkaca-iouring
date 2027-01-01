//! The hooks for the advanced features of io_uring. A hook exists only if the kernel has its feature.
//!
//! They are the plumbing: ready-made entries and registrations, and two settings of the ring. What is built with them, such as a pool of buffers or a stream of
//! connections, is for crates on top. An entry goes to [`Handle::start_entries`](crate::ring::Handle::start_entries), which says what its caller promises, or is what an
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
//! | a thread of the kernel takes the entries: no system call to submit | the setting `sq_poll` | 5.13 |
//! | asking the device for completions instead of waiting for its interrupt | the setting `io_poll` | 5.1 |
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
//! [`GkRingBuilder`](gatotkaca_iouring_contracts::builder::GkRingBuilder):
//!
//! ```
//! # #[cfg(kernel = "5.13")] {
//! use std::time::Duration;
//! use gatotkaca_iouring_contracts::builder::{GkRingBuilder, SqPoll};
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
mod entries;
#[cfg(kernel = "5.15")]
mod register;

#[cfg(kernel = "5.18")]
pub use self::address::InboxAddress;
#[cfg(kernel = "6.4")]
pub use self::alarm::Alarm;
pub use self::entries::*;
#[cfg(kernel = "5.15")]
pub use self::register::*;
