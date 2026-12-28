//! The buffers of the `bytes` crate, plugged in from outside: this file stands for another crate, and the library does not
//! know `bytes`. Rows P57 to P59 of docs/PARITY.md. The two implementations can be taken over as they are.

mod common;

use adaptif_gatotkaca_iouring::buf::{IoBuf, IoBufMut};
use bytes::{Bytes, BytesMut};

/// Marks the implementations of this crate.
enum ForBytes {}

// SAFETY: the bytes are static, on the heap, or an owner's that `Bytes` keeps on the heap. Nobody can change them while
// this handle exists.
unsafe impl IoBuf<ForBytes> for Bytes {
    fn read_ptr(&self) -> *const u8 {
        self.as_ptr()
    }

    fn bytes_init(&self) -> usize {
        self.len()
    }
}

// SAFETY: the bytes are on the heap, and only this handle reaches them.
unsafe impl IoBuf<ForBytes> for BytesMut {
    fn read_ptr(&self) -> *const u8 {
        self.as_ptr()
    }

    fn bytes_init(&self) -> usize {
        self.len()
    }
}

// SAFETY: the room is `capacity` bytes on the heap that no other handle reaches, also when the allocation is shared with
// parts split off.
unsafe impl IoBufMut<ForBytes> for BytesMut {
    fn write_ptr(&mut self) -> *mut u8 {
        // Not `as_mut_ptr`: that is the pointer of a slice of the initialized bytes, and may not be used past them. The
        // spare room of an empty buffer is all of it.
        let len = self.len();
        // SAFETY: zero bytes are always initialized.
        unsafe { self.set_len(0) };
        let ptr = self.spare_capacity_mut().as_mut_ptr().cast();
        // SAFETY: as before; nothing was written.
        unsafe { self.set_len(len) };
        ptr
    }

    fn bytes_total(&mut self) -> usize {
        self.capacity()
    }

    unsafe fn set_init(&mut self, len: usize) {
        // SAFETY: the caller promises `len` initialized bytes inside the capacity.
        unsafe { self.set_len(len) }
    }
}

/// Write `bytes` the way the kernel would. Generic over the implementation, as the operations are.
fn fill<B: IoBufMut<By>, By>(buf: &mut B, bytes: &[u8]) {
    assert!(bytes.len() <= buf.bytes_total());
    // SAFETY: the buffer has room for `bytes` (checked), and they are initialized after the copy.
    unsafe {
        buf.write_ptr().copy_from_nonoverlapping(bytes.as_ptr(), bytes.len());
        buf.set_init(bytes.len());
    }
}

fn read<B: IoBuf<By>, By>(buf: &B) -> &[u8] {
    // SAFETY: the contract of `IoBuf`.
    unsafe { std::slice::from_raw_parts(buf.read_ptr(), buf.bytes_init()) }
}

#[test]
fn p58_a_bytes_mut_is_filled_up_to_its_capacity_and_takes_the_new_length() {
    let mut buf = BytesMut::with_capacity(64);
    buf.extend_from_slice(b"old bytes");
    // Past the initialized bytes, which is what miri has to accept.
    fill(&mut buf, &[7; 64]);
    assert_eq!(&buf[..], [7; 64]);
    fill(&mut buf, b"new");
    assert_eq!(read(&buf), b"new", "nothing old behind it");
    let mut empty = BytesMut::new();
    fill(&mut empty, b"");
    assert_eq!((empty.bytes_total(), empty.len()), (0, 0));
}

#[test]
fn p58_receiving_behind_a_message_split_off() {
    let mut buf = BytesMut::with_capacity(16);
    fill(&mut buf, b"message|par");
    let message = buf.split_to(7).freeze();
    // Both are parts of one allocation now.
    let len = buf.len();
    let mut rest = buf.into_slice_mut(len..);
    assert_eq!(rest.bytes_total(), 16 - 7 - len);
    fill(&mut rest, b"tial!");
    assert_eq!((read(&message), &rest.into_inner().freeze()[..]), (&b"message"[..], &b"|partial!"[..]));
}

#[test]
fn p57_p59_bytes_keep_their_own_slice() {
    let whole = Bytes::from(b"header body".to_vec());
    // With `IoBuf` in scope this is still the method of `Bytes`. A trait method `slice(self)` would come before it.
    let body: Bytes = whole.slice(7..);
    assert_eq!((read(&body), body.read_ptr()), (&b"body"[..], whole.read_ptr().wrapping_add(7)));
    assert_eq!(read(&whole.into_slice(..6)), b"header");
    let owned = Bytes::from_owner([1u8, 2, 3]);
    let before = owned.read_ptr();
    let moved = Box::new(owned);
    assert_eq!((read(&*moved), moved.read_ptr()), (&[1u8, 2, 3][..], before));
}

#[cfg(all(feature = "fs", feature = "net", not(miri)))] // io_uring is a system call miri does not know.
#[test]
fn p57_p58_bytes_travel_without_a_copy() {
    use adaptif_gatotkaca_iouring::{
        fs, net,
        ring::{Ring, SharedFd},
    };
    use std::os::{fd::OwnedFd, unix::net::UnixStream};

    let ring = Ring::new(8).unwrap();
    let (client, server) = UnixStream::pair().unwrap();
    let (client, server) = (SharedFd::new(client), SharedFd::new(server));
    common::block_on(&ring, async {
        // Nothing here names `ForBytes`.
        let message = Bytes::from(b"first|second".to_vec());
        let (n, back) = net::send(&ring, &client, message.slice(..9), 0).await;
        assert_eq!((n.unwrap(), back.as_ptr()), (9, message.as_ptr()));
        let mut buf = BytesMut::with_capacity(64);
        buf.extend_from_slice(b"old bytes that are longer than the message");
        let place = buf.as_ptr();
        let (n, mut buf) = net::recv(&ring, &server, buf, 0).await;
        assert_eq!((n.unwrap(), &buf[..], buf.as_ptr()), (9, &b"first|sec"[..], place));
        let first = buf.split_to(6).freeze();
        net::send(&ring, &client, message.slice(9..), 0).await.0.unwrap();
        // Behind the half message, in the same allocation as `first`.
        let len = buf.len();
        let (n, rest) = net::recv(&ring, &server, buf.into_slice_mut(len..), 0).await;
        let second = rest.into_inner().freeze();
        assert_eq!((n.unwrap(), &first[..], &second[..]), (3, &b"first|"[..], &b"second"[..]));
        assert_eq!(second.as_ptr(), place.wrapping_add(6));

        let (reader, writer) = common::pipe();
        let (reader, writer) = (SharedFd::new(OwnedFd::from(reader)), SharedFd::new(OwnedFd::from(writer)));
        assert_eq!(fs::write(&ring, &writer, second.clone()).await.0.unwrap(), 6);
        assert_eq!(fs::read(&ring, &reader, BytesMut::with_capacity(8)).await.1, second);
        // The buffers of the standard library beside them.
        fs::write(&ring, &writer, "text").await.0.unwrap();
        assert_eq!(fs::read(&ring, &reader, vec![0; 8]).await.1, b"text");
    });
}
