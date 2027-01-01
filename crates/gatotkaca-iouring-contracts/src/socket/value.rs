//! The values of options, as the bytes the kernel reads.

use std::{
    ffi::{OsStr, c_int},
    os::unix::ffi::OsStrExt,
    time::Duration,
};

/// The longest value: a group of IPv6 with its interface.
const LONGEST: usize = 20;
/// The longest name of an interface or of a way to control congestion, without the zero at its end (`IFNAMSIZ`, `TCP_CA_NAME_MAX`). The kernel
/// cuts a longer one, and could so find another.
const LONGEST_NAME: usize = 15;

/// The value of an option.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Value {
    /// The first `len` of these. The kernel copies them, so they need no alignment.
    Bytes { bytes: [u8; LONGEST], len: u8 },
    /// The caller gave one that cannot be right.
    Invalid,
}

/// The fields of a struct, one behind the other. None that is used here has a gap.
pub(super) fn fields<const N: usize>(fields: [&[u8]; N]) -> Value {
    let (mut bytes, mut len) = ([0; LONGEST], 0);
    for byte in fields.into_iter().flatten() {
        let Some(place) = bytes.get_mut(usize::from(len)) else { return Value::Invalid };
        *place = *byte;
        len += 1;
    }
    Value::Bytes { bytes, len }
}

pub(super) fn int(value: c_int) -> Value {
    fields([&value.to_ne_bytes()])
}

pub(super) fn flag(on: bool) -> Value {
    int(on.into())
}

/// A number that the kernel reads as an `int`, in which a larger one would be negative.
pub(super) fn number(value: u32) -> Value {
    c_int::try_from(value).map_or(Value::Invalid, int)
}

/// A number that the kernel reads without a sign.
pub(super) fn unsigned(value: u32) -> Value {
    fields([&value.to_ne_bytes()])
}

/// The time in units of `unit`, rounded up: a short time is not none.
fn units(time: Duration, unit: Duration) -> c_int {
    c_int::try_from(time.as_nanos().div_ceil(unit.as_nanos())).unwrap_or(c_int::MAX) // UNWRAP: the longest instead of a longer one.
}

pub(super) fn seconds(time: Duration) -> Value {
    int(units(time, Duration::from_secs(1)))
}

pub(super) fn millis(time: Duration) -> Value {
    int(units(time, Duration::from_millis(1)))
}

pub(super) fn micros(time: Duration) -> Value {
    int(units(time, Duration::from_micros(1)))
}

/// Whether, and for how many seconds.
pub(super) fn switched_seconds(on: bool, time: Duration) -> Value {
    fields([&c_int::from(on).to_ne_bytes(), &units(time, Duration::from_secs(1)).to_ne_bytes()])
}

/// A `timeval` with 64 bits for each field, whatever the C library has. Zero is no limit for the kernel, so the caller cannot mean it; that is
/// `Duration::MAX`.
pub(super) fn limit(time: Duration) -> Value {
    if time.is_zero() {
        return Value::Invalid;
    }
    let micros = if time == Duration::MAX { 0 } else { time.as_nanos().div_ceil(1000) };
    // UNWRAP: the longest instead of a longer one.
    let seconds = i64::try_from(micros / 1_000_000).unwrap_or(i64::MAX);
    let rest = (micros % 1_000_000) as i64;
    fields([&seconds.to_ne_bytes(), &rest.to_ne_bytes()])
}

pub(super) fn name(name: &OsStr) -> Value {
    let bytes = name.as_bytes();
    // A zero would end it early, and so name another.
    if bytes.len() > LONGEST_NAME || bytes.contains(&0) { Value::Invalid } else { fields([bytes]) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_time_is_rounded_up_and_cut_to_the_longest() {
        let ns = Duration::from_nanos(1);
        for (time, in_seconds, in_millis) in [
            (Duration::ZERO, 0, 0),
            (ns, 1, 1),
            (Duration::from_millis(1000), 1, 1000),
            (Duration::from_millis(1000) + ns, 2, 1001),
            (Duration::MAX, c_int::MAX, c_int::MAX),
        ] {
            assert_eq!((seconds(time), millis(time)), (int(in_seconds), int(in_millis)), "{time:?}");
        }
        assert_eq!(micros(Duration::from_micros(3) + ns), int(4));
        assert_eq!(switched_seconds(true, ns), fields([&1i32.to_ne_bytes(), &1i32.to_ne_bytes()]));
    }

    #[test]
    fn a_limit_is_never_none_by_chance() {
        let timeval = |seconds: i64, micros: i64| fields([&seconds.to_ne_bytes(), &micros.to_ne_bytes()]);
        let ns = Duration::from_nanos(1);
        assert_eq!(limit(Duration::ZERO), Value::Invalid);
        assert_eq!(limit(Duration::MAX), timeval(0, 0), "no limit");
        assert_eq!(limit(ns), timeval(0, 1));
        assert_eq!(limit(Duration::from_secs(2) - ns), timeval(2, 0), "carried over");
        assert_eq!(limit(Duration::from_millis(2500)), timeval(2, 500_000));
        assert_eq!(limit(Duration::from_secs(u64::MAX)), timeval(i64::MAX, 0));
    }

    #[test]
    fn what_would_become_another_value_is_refused() {
        assert_eq!(number(i32::MAX as u32), int(i32::MAX));
        assert_eq!(number(i32::MAX as u32 + 1), Value::Invalid);
        assert_eq!(unsigned(u32::MAX), int(-1), "all its bits");
        assert_eq!(name(OsStr::new("fifteen-letters")), fields([b"fifteen-letters"]));
        for wrong in ["sixteen--letters", "lo\0"] {
            assert_eq!(name(OsStr::new(wrong)), Value::Invalid, "{wrong:?}");
        }
        assert_eq!(fields([&[0; 16], &[0; 4]]), Value::Bytes { bytes: [0; LONGEST], len: 20 });
        assert_eq!(fields([&[0; 21]]), Value::Invalid);
    }
}
