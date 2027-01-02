//! Helpers for the entries of `fs`, `net` and the hooks of `advanced`: the flags, the length and the buffers they carry.

#[cfg(any(feature = "fs", feature = "net"))]
use gatotkaca_iouring_contracts::buf::{IoBuf, IoBufMut};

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

/// How many buffers the kernel takes at once. More are left out, as in the standard library: a short transfer.
#[cfg(any(feature = "fs", feature = "net"))]
const MOST_PIECES: usize = libc::UIO_MAXIOV as usize;

/// Where the kernel is to write, one buffer after the other. The list has to stay in place until it has.
#[cfg(any(feature = "fs", feature = "net"))]
pub(crate) fn pieces_to_fill<B: IoBufMut<By>, By: 'static>(bufs: &mut [B]) -> Vec<libc::iovec> {
    let piece = |buf: &mut B| libc::iovec { iov_base: buf.write_ptr().cast(), iov_len: buf.bytes_total() };
    bufs.iter_mut().take(MOST_PIECES).map(piece).collect()
}

/// What the kernel is to read, one buffer after the other. The list has to stay in place until it has.
#[cfg(any(feature = "fs", feature = "net"))]
pub(crate) fn pieces_to_send<B: IoBuf<By>, By: 'static>(bufs: &[B]) -> Vec<libc::iovec> {
    let piece = |buf: &B| libc::iovec { iov_base: buf.read_ptr().cast_mut().cast(), iov_len: buf.bytes_init() };
    bufs.iter().take(MOST_PIECES).map(piece).collect()
}

/// Tell `buf` that the first of `n` bytes are in it, as many as fit. Returns how many are left for the next buffer.
///
/// # Safety
/// They were written: by the kernel, or before it was asked.
#[cfg(any(feature = "fs", feature = "net"))]
pub(crate) unsafe fn received<B: IoBufMut<By>, By: 'static>(buf: &mut B, n: usize) -> usize {
    let here = n.min(buf.bytes_total());
    // SAFETY: the caller's promise.
    unsafe { buf.set_init(here) };
    n - here
}

/// Tell `bufs` that `n` bytes are in them, each full before the next. Those that nothing came for are empty then.
///
/// # Safety
/// As for [`received`].
#[cfg(any(feature = "fs", feature = "net"))]
pub(crate) unsafe fn received_in_pieces<B: IoBufMut<By>, By: 'static>(bufs: &mut [B], n: usize) {
    // SAFETY: the caller's promise.
    bufs.iter_mut().fold(n, |left, buf| unsafe { received(buf, left) });
}

#[cfg(all(test, any(feature = "fs", feature = "net")))]
mod tests {
    use super::*;

    /// What the kernel does with the pieces, in small: fill each before the next.
    fn fill(pieces: &[libc::iovec], bytes: &[u8]) -> usize {
        let mut rest = bytes;
        for piece in pieces {
            let (here, later) = rest.split_at(rest.len().min(piece.iov_len));
            // SAFETY: the piece is that long, and its buffer is alive and lent to nobody.
            unsafe { piece.iov_base.cast::<u8>().copy_from_nonoverlapping(here.as_ptr(), here.len()) };
            rest = later;
        }
        bytes.len() - rest.len()
    }

    #[test]
    fn pieces_are_filled_one_after_the_other() {
        for (bytes, expected) in [(&b""[..], ["", "", "", ""]), (b"abc", ["abc", "", "", ""]), (b"abcdefghijk", ["abc", "", "defgh", "ij"])]
        {
            let mut bufs = [3, 0, 5, 2].map(|room| {
                let mut buf = Vec::with_capacity(room);
                buf.resize(room / 2, b'?');
                buf
            });
            let n = fill(&pieces_to_fill(&mut bufs), bytes);
            // SAFETY: `fill` wrote them.
            unsafe { received_in_pieces(&mut bufs, n) };
            assert_eq!(bufs, expected.map(|text| text.as_bytes().to_vec()));
        }
    }

    #[test]
    fn what_is_sent_is_what_is_there_and_no_more_pieces_than_the_kernel_takes() {
        let mut long = Vec::with_capacity(64);
        long.extend_from_slice(b"content");
        let bufs = [long, Vec::new(), b"more".to_vec()];
        let lens: Vec<usize> = pieces_to_send(&bufs).iter().map(|piece| piece.iov_len).collect();
        assert_eq!(lens, [7, 0, 4]);
        let mut many = vec![Vec::<u8>::new(); MOST_PIECES + 1];
        assert_eq!((pieces_to_send(&many).len(), pieces_to_fill(&mut many).len()), (MOST_PIECES, MOST_PIECES));
    }
}
