//! Helpers for the entries of `fs`, `net` and the hooks of `advanced`: the flags and the length they carry.

/// `flags` with the safety flag `safety`, if the settings of the ring want it. If not, the caller's own flags stand.
#[cfg(any(feature = "fs", feature = "net", kernel = "5.19"))]
pub(crate) fn with_safety(flags: i32, safety: i32, wanted: bool) -> i32 {
    if wanted { flags | safety } else { flags }
}

/// The flags of a send, with `MSG_NOSIGNAL` as the settings want it.
#[cfg(any(feature = "net", kernel = "6.0"))]
pub(crate) fn send_flags(ring: &crate::ring::Handle, flags: i32) -> i32 {
    with_safety(flags, libc::MSG_NOSIGNAL, ring.settings().send_no_signal)
}

/// The length of a buffer as an entry holds it. A longer buffer is used in part, which is a short read or write.
#[cfg(any(feature = "fs", feature = "net"))]
pub(crate) fn entry_len(len: usize) -> u32 {
    // UNWRAP: does not panic. A length that does not fit is cut, as said above.
    u32::try_from(len).unwrap_or(u32::MAX)
}
