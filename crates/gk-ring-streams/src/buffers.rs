//! The memory of a group of buffers: the ring the kernel picks from, and the buffers in it. No system calls, so that miri can run it.
//!
//! The kernel takes the buffer that was put in the ring first, which is the one that nobody used for longest: with many in there, each
//! message lands in memory that left the caches long ago. So only a few are in the ring, as many as the kernel was seen to need between two
//! looks at its completions. The others are on a stack, and the one that was used last comes back first.

use std::{
    alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error},
    ptr::NonNull,
};

use bytes::BytesMut;
use gk_ring_contracts::{buf::IoBufMut, errors::RingError};
use gk_ring_core::io_uring::types::BufRingEntry;

/// The most entries the kernel takes.
const MOST: u16 = 1 << 15;
/// What the kernel wants the ring to begin at: a page. Of those that Linux has on any machine, the largest.
const PAGE: usize = 1 << 16;

/// `struct io_uring_buf` of the kernel. In the first entry `resv` is the tail, which the kernel reads at any time: so the fields are written
/// through raw pointers, and there is never a Rust reference to an entry.
#[repr(C)]
struct Entry {
    addr: u64,
    len: u32,
    bid: u16,
    resv: u16,
}

const _: () = assert!(size_of::<Entry>() == size_of::<BufRingEntry>() && align_of::<Entry>() == align_of::<BufRingEntry>());

/// The buffers of a group.
///
/// Each in the ring has a number. The buffer of a number is in `slots` while the kernel may write to it, and else the number is in `holes`.
/// There are never more buffers than numbers, in the ring and taken together.
pub(crate) struct Buffers {
    /// The ring: `slots.len()` entries, the free buffers in the order the kernel picks them.
    entries: NonNull<BufRingEntry>,
    layout: Layout,
    /// How many buffers were put in the ring so far. It wraps, as the kernel counts it.
    tail: u16,
    slots: Box<[BytesMut]>,
    holes: Vec<u16>,
    /// The buffers that are neither in the ring nor taken, the one used last on top.
    reserve: Vec<BytesMut>,
    /// How many are taken and not given back.
    taken: u16,
    /// How many are to be in the ring.
    wanted: u16,
    size: u32,
}

impl Buffers {
    /// A group of at most `count` buffers of `size` bytes, `wanted` of them in the ring. There are none before [`fill`](Self::fill).
    pub(crate) fn new(count: u16, wanted: u16, size: u32) -> Result<Self, RingError> {
        if !count.is_power_of_two() || count > MOST {
            return Err(RingError::InvalidArgument);
        }
        let layout = Layout::array::<BufRingEntry>(count.into()).and_then(|layout| layout.align_to(PAGE));
        let layout = layout.map_err(|_| RingError::InvalidArgument)?;
        // SAFETY: the layout has a size, as `count` is not zero.
        let Some(entries) = NonNull::new(unsafe { alloc_zeroed(layout) }) else { handle_alloc_error(layout) };
        let slots = (0..count).map(|_| BytesMut::new()).collect();
        let (holes, wanted) = ((0..count).collect(), wanted.clamp(1, count));
        Ok(Self { entries: entries.cast(), layout, tail: 0, slots, holes, reserve: Vec::new(), taken: 0, wanted, size: size.max(1) })
    }

    pub(crate) fn entries(&self) -> NonNull<BufRingEntry> {
        self.entries
    }

    pub(crate) fn count(&self) -> u16 {
        // `new` made as many as a `u16` says.
        self.slots.len() as u16
    }

    pub(crate) fn size(&self) -> usize {
        self.size as usize
    }

    /// Whether the kernel has a buffer. It can have used it by now, which it tells later.
    pub(crate) fn any_free(&self) -> bool {
        self.holes.len() < self.slots.len()
    }

    /// The kernel found no buffer: it needs one more at once than it had.
    pub(crate) fn ran_dry(&mut self) {
        self.wanted = self.wanted.saturating_add(1).min(self.count());
        self.fill();
    }

    /// Put buffers in the ring until as many are there as are wanted, or all are in use.
    pub(crate) fn fill(&mut self) {
        // In the ring are as many as there are numbers without a hole.
        while self.slots.len() - self.holes.len() < self.wanted.min(self.count() - self.taken).into() {
            // UNWRAP: does not panic. Without one on the stack, `publish` gets memory.
            let buf = self.reserve.pop().unwrap_or_default();
            self.publish(buf);
        }
    }

    /// Take back what [`take`](Self::take) handed out, or what is left of it.
    pub(crate) fn give(&mut self, buf: BytesMut) {
        self.taken = self.taken.saturating_sub(1);
        // Without room its memory was kept as a whole: there is nothing to use again.
        if buf.capacity() > 0 {
            self.reserve.push(buf);
        }
        self.fill();
    }

    /// Hand the memory of `buf` to the kernel. If its room is too small, because bytes of it were kept, it gets new memory.
    fn publish(&mut self, mut buf: BytesMut) {
        let Some(id) = self.holes.pop() else { return };
        buf.clear();
        buf.reserve(self.size());
        // The place in the ring: there are as many as numbers, a power of two.
        let place = usize::from(self.tail & (self.count() - 1));
        // SAFETY: `place` is inside the ring. The kernel does not read this entry before the tail says so. The buffer has room for `size` bytes and
        // stays in its slot, where nobody touches it, until the kernel took it.
        unsafe {
            let entry = self.entries.as_ptr().cast::<Entry>().add(place);
            (&raw mut (*entry).addr).write(buf.write_ptr().expose_provenance() as u64);
            (&raw mut (*entry).len).write(self.size);
            (&raw mut (*entry).bid).write(id);
        }
        self.slots[usize::from(id)] = buf;
        self.tail = self.tail.wrapping_add(1);
        // SAFETY: the start of the ring, with every entry before `tail` filled in.
        unsafe { BufRingEntry::publish_tail(self.entries.as_ptr(), self.tail) };
    }

    /// The buffer `id`, into which the kernel wrote `len` bytes. Another takes its place. Empty if the kernel has none of that number,
    /// which it never says. [`give`](Self::give) back each that is not empty.
    ///
    /// # Safety
    /// The kernel wrote that much there, and is done with the buffer.
    pub(crate) unsafe fn take(&mut self, id: u16, len: usize) -> BytesMut {
        let Some(slot) = self.slots.get_mut(usize::from(id)) else { return BytesMut::new() };
        let mut buf = std::mem::take(slot);
        // A buffer in a slot has room for `size` bytes, an empty slot none.
        if buf.capacity() > 0 {
            self.holes.push(id);
            self.taken += 1;
            // SAFETY: the caller's promise; not more than the kernel was told there is.
            unsafe { buf.set_init(len.min(self.size as usize)) };
            self.fill();
        }
        buf
    }
}

impl Drop for Buffers {
    fn drop(&mut self) {
        // SAFETY: made in `new` with this layout.
        unsafe { dealloc(self.entries.as_ptr().cast(), self.layout) };
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU16, Ordering::Acquire};

    use super::*;

    /// What the kernel does: pick the next buffer of the ring and write `bytes` to it. Returns its number.
    fn pick(buffers: &mut Buffers, head: &mut u16, bytes: &[u8]) -> u16 {
        // SAFETY: the ring is there, and only the tail is changed while others look.
        let (tail, id) = unsafe {
            let tail = (*BufRingEntry::tail(buffers.entries.as_ptr()).cast::<AtomicU16>()).load(Acquire);
            let entry = buffers.entries.as_ptr().cast::<Entry>().add(usize::from(*head & (buffers.count() - 1)));
            (tail, (&raw const (*entry).bid).read())
        };
        assert_ne!(tail, *head, "no buffer is left");
        *head = head.wrapping_add(1);
        // Through the buffer: miri does not follow an address that was a number.
        let buf = &mut buffers.slots[usize::from(id)];
        assert!(buf.bytes_total() >= bytes.len());
        // SAFETY: there is room.
        unsafe { buf.write_ptr().copy_from_nonoverlapping(bytes.as_ptr(), bytes.len()) };
        id
    }

    fn full(count: u16, wanted: u16, size: u32) -> Result<Buffers, RingError> {
        let mut buffers = Buffers::new(count, wanted, size)?;
        buffers.fill();
        Ok(buffers)
    }

    /// How many are in the ring, taken and on the stack.
    fn counts(buffers: &Buffers) -> (usize, u16, usize) {
        (buffers.slots.len() - buffers.holes.len(), buffers.taken, buffers.reserve.len())
    }

    #[test]
    fn a_buffer_goes_round_in_the_same_memory_unless_it_is_kept() -> Result<(), RingError> {
        let (mut buffers, mut head, mut kept, mut places) = (full(2, 2, 8)?, 0, Vec::new(), Vec::new());
        // More rounds than the ring has places.
        for round in 0..12u8 {
            let id = pick(&mut buffers, &mut head, &[round; 5]);
            // SAFETY: just written.
            let mut buf = unsafe { buffers.take(id, 5) };
            assert_eq!(buf, [round; 5][..]);
            places.push(buf.as_ptr());
            match round {
                4 => kept.push((round, buf.split())),
                5 => kept.push((round, std::mem::take(&mut buf))),
                _ => {}
            }
            buffers.give(buf);
            assert_eq!(buffers.taken, 0);
        }
        assert!(kept.iter().all(|(round, bytes)| bytes == &[*round; 5][..]), "nobody wrote over them");
        for rounds in [0..4, 6..10] {
            assert!(rounds.clone().all(|round| places[round] == places[round + 2]), "the two take turns");
            assert!(rounds.start == 0 || rounds.clone().all(|round| !places[4..6].contains(&places[round])));
        }
        Ok(())
    }

    #[test]
    fn the_one_used_last_comes_first_and_the_cold_ones_stay_away() -> Result<(), RingError> {
        let (mut buffers, mut head) = (full(64, 2, 8)?, 0);
        let mut places = std::collections::HashSet::new();
        for _ in 0..200 {
            let id = pick(&mut buffers, &mut head, b"x");
            // SAFETY: just written.
            let buf = unsafe { buffers.take(id, 1) };
            assert_eq!(counts(&buffers), (2, 1, 0), "another took its place at once");
            places.insert(buf.as_ptr());
            buffers.give(buf);
            assert_eq!(counts(&buffers), (2, 0, 1));
        }
        assert_eq!(places.len(), 3);
        buffers.ran_dry();
        assert_eq!(counts(&buffers), (3, 0, 0));
        let ids = [(); 3].map(|()| pick(&mut buffers, &mut head, b"x"));
        // SAFETY: just written.
        let taken = ids.map(|id| unsafe { buffers.take(id, 1) });
        let last = taken[2].as_ptr();
        taken.into_iter().for_each(|buf| buffers.give(buf));
        buffers.ran_dry();
        assert!(buffers.slots.iter().any(|buf| buf.as_ptr() == last), "it was used last");
        assert_eq!(counts(&buffers), (4, 0, 2));
        Ok(())
    }

    #[test]
    fn there_are_never_more_than_were_asked_for() -> Result<(), RingError> {
        let (mut buffers, mut head, mut held) = (full(4, 3, 4)?, 0, Vec::new());
        for in_ring in [3, 2, 1, 0] {
            let id = pick(&mut buffers, &mut head, b"abcd");
            // SAFETY: just written, no more than 4 bytes.
            held.push(unsafe { buffers.take(id, 9) });
            assert_eq!((counts(&buffers).0, buffers.any_free()), (in_ring, in_ring > 0));
            // SAFETY: the kernel has none of these numbers.
            let none = unsafe { [buffers.take(id, 4).capacity(), buffers.take(7, 4).capacity()] };
            assert!(none[1] == 0 && (none[0] == 0 || in_ring > 0));
            if none[0] > 0 {
                // The number was in use again at once, which only this test asks for.
                return Ok(());
            }
        }
        for _ in 0..9 {
            buffers.ran_dry();
        }
        assert_eq!((counts(&buffers), buffers.wanted), ((0, 4, 0), 4));
        for buf in held {
            assert_eq!(buf, b"abcd"[..]);
            buffers.give(buf);
        }
        assert_eq!(counts(&buffers), (4, 0, 0));
        Ok(())
    }

    #[test]
    fn the_count_wraps() -> Result<(), RingError> {
        let (mut buffers, mut head) = (Buffers::new(1, 1, 1)?, 0);
        let rounds = if cfg!(miri) { 300 } else { 70_000 };
        if cfg!(miri) {
            // Near the end.
            (buffers.tail, head) = (u16::MAX - 100, u16::MAX - 100);
        }
        buffers.fill();
        for _ in 0..rounds {
            let id = pick(&mut buffers, &mut head, b"x");
            // SAFETY: just written.
            let buf = unsafe { buffers.take(id, 1) };
            assert_eq!(buf, b"x"[..]);
            buffers.give(buf);
        }
        Ok(())
    }

    #[test]
    fn a_count_that_the_kernel_would_refuse() {
        for count in [0, 3, MOST + 1, u16::MAX] {
            assert_eq!(Buffers::new(count, 1, 8).err(), Some(RingError::InvalidArgument), "{count}");
        }
        assert!(Buffers::new(MOST, 0, 0).is_ok_and(|buffers| (buffers.size(), buffers.wanted) == (1, 1)));
    }
}
