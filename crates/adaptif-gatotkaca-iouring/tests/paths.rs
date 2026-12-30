//! Each feature puts its part where the documentation says, and `with_target!` works for one who depends on this crate alone: this file
//! names no other crate. Run with one feature at a time by `just check`, which finds a feature that lacks another.
#![allow(unused_imports, reason = "a part that is compiled is named, whether or not a test uses it")]

#[cfg(feature = "contracts")]
use adaptif_gatotkaca_iouring::contracts::target::Target;
#[cfg(feature = "fs")]
use adaptif_gatotkaca_iouring::fs::OpenOptions;
#[cfg(feature = "net")]
use adaptif_gatotkaca_iouring::net::Address;
#[cfg(feature = "scheduler")]
use adaptif_gatotkaca_iouring::scheduler::Scheduler;
#[cfg(feature = "streams")]
use adaptif_gatotkaca_iouring::streams::{Pool, net::TcpStream};
#[cfg(feature = "timer-wheel")]
use adaptif_gatotkaca_iouring::timer_wheel::Wheel;
#[cfg(feature = "timers")]
use adaptif_gatotkaca_iouring::timers::GlobalTimer;
#[cfg(feature = "utils")]
use adaptif_gatotkaca_iouring::utils::GkRingArc;
#[cfg(feature = "ring")]
use adaptif_gatotkaca_iouring::{
    advanced,
    io_uring::{opcode, squeue::Entry},
    ring::Handle,
    with_target,
};
#[cfg(feature = "bytes")]
use adaptif_gatotkaca_iouring::{bytes::BytesMut, ring_bytes::ForBytes};

#[cfg(feature = "ring")]
#[test]
fn with_target_takes_both_kinds_of_file() {
    for target in [Target::Fd(3), Target::Fixed(3)] {
        // That it is built for each kind is the point: the two arms of the macro name different types of `io_uring`.
        let _entry: Entry = with_target!(target, |fd| opcode::Fsync::new(fd).build());
    }
}
