//! What is registered with the kernel once and used by many entries.

use std::{io, os::fd::RawFd, ptr::NonNull};

use io_uring::types::{BufRingEntry, IOU_PBUF_RING_INC, IOU_PBUF_RING_MMAP};

use crate::ring::Handle;

/// Register the descriptor of the ring itself, which building it did already unless the setting
/// [`register_ring_fd`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.register_ring_fd) is off or there was no place left: from then on the ring enters the kernel by its place in a table of this thread, which
/// spares the kernel to look up the file each time: about 40 ns of each system call (Linux 7.0).
///
/// A thread has 16 such places, for all its rings together: with none left this fails with `EBUSY`, and the ring goes on as before.
/// `EEXIST` means that it is registered already, so this also tells whether it is. Closing the ring gives the place back.
#[cfg(kernel = "5.18")]
pub fn register_ring_fd(ring: &Handle) -> io::Result<()> {
    ring.with_submitter(|submitter| submitter.register_ring_fd())?
}

/// Undo that, and give the place back for another ring of this thread. `EINVAL` means that there is nothing to undo.
#[cfg(kernel = "5.18")]
pub fn unregister_ring_fd(ring: &Handle) -> io::Result<()> {
    ring.with_submitter(|submitter| submitter.unregister_ring_fd())?
}

/// Limit how many worker threads the kernel starts for this thread: for files that have an end, such as those on a disk, and for all
/// others. Zero leaves a limit as it is. Returns the limits there were.
#[cfg(kernel = "5.15")]
pub fn max_workers(ring: &Handle, files: u32, others: u32) -> io::Result<(u32, u32)> {
    let mut limits = [files, others];
    ring.with_submitter(|submitter| submitter.register_iowq_max_workers(&mut limits))??;
    let [files, others] = limits;
    Ok((files, others))
}

/// Make a table of `slots` registered buffers, all empty. A ring has one.
#[cfg(kernel = "5.19")]
pub fn register_buffers(ring: &Handle, slots: u32) -> io::Result<()> {
    ring.with_submitter(|submitter| submitter.register_buffers_sparse(slots))?
}

/// Put `len` bytes of memory in `slot` of the table of buffers, in place of what is there. The kernel keeps the pages in memory, which
/// counts as locked memory of the user (`RLIMIT_MEMLOCK`).
///
/// One at a time: of several, the kernel takes those before the first that is wrong, and `io-uring` does not say how many.
///
/// # Safety
/// The memory stays valid until the slot has other memory or none, or the ring is closed, and what was started with it has ended.
#[cfg(kernel = "5.19")]
pub unsafe fn set_buffer(ring: &Handle, slot: u32, memory: *mut u8, len: usize) -> io::Result<()> {
    let buffer = libc::iovec { iov_base: memory.cast(), iov_len: len };
    // SAFETY: the caller's promise.
    ring.with_submitter(|submitter| unsafe { submitter.register_buffers_update(slot, &[buffer], None) })?
}

/// Empty `slot` of the table of buffers. The kernel lets go of the memory once what was started with it has ended.
#[cfg(kernel = "5.19")]
pub fn clear_buffer(ring: &Handle, slot: u32) -> io::Result<()> {
    // SAFETY: no memory.
    unsafe { set_buffer(ring, slot, std::ptr::null_mut(), 0) }
}

/// Take the table of buffers away.
#[cfg(kernel = "5.19")]
pub fn unregister_buffers(ring: &Handle) -> io::Result<()> {
    ring.with_submitter(|submitter| submitter.unregister_buffers())?
}

/// Make a table of `slots` registered files, all empty. A ring has one. [`Target::Fixed`](gatotkaca_iouring_contracts::target::Target::Fixed) names a slot.
#[cfg(kernel = "5.19")]
pub fn register_files(ring: &Handle, slots: u32) -> io::Result<()> {
    ring.with_submitter(|submitter| submitter.register_files_sparse(slots))?
}

/// Put `files` in the table from the slot `first` on, in place of what is there; -1 empties a slot. The file descriptors can be closed
/// afterwards. Returns how many slots were changed: fewer than asked for if one in the middle is wrong.
#[cfg(kernel = "5.19")]
pub fn set_files(ring: &Handle, first: u32, files: &[RawFd]) -> io::Result<usize> {
    ring.with_submitter(|submitter| submitter.register_files_update(first, files))?
}

/// Let the kernel pick only among `count` slots of the table of files, from `first` on, where an entry leaves that to it. So it
/// never takes one the caller hands out itself.
#[cfg(kernel = "6.0")]
pub fn let_kernel_pick(ring: &Handle, first: u32, count: u32) -> io::Result<()> {
    ring.with_submitter(|submitter| submitter.register_file_alloc_range(first, count))?
}

/// Take the table of files away.
#[cfg(kernel = "5.19")]
pub fn unregister_files(ring: &Handle) -> io::Result<()> {
    ring.with_submitter(|submitter| submitter.unregister_files())?
}

/// Where the ring of a group of buffers is: the list of its buffers that are free.
#[cfg(kernel = "5.19")]
#[derive(Clone, Copy, Debug)]
pub enum BufRingMemory {
    /// In memory of the caller, which begins at a page.
    Own(NonNull<BufRingEntry>),
    /// The kernel makes it. Map it with `mmap(2)` on the file descriptor of the ring, at the offset `buf_ring_offset`. Linux 6.4.
    #[cfg(kernel = "6.4")]
    Kernel,
}

/// How a group's buffers are used up.
#[cfg(kernel = "5.19")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BufRingUse {
    /// A completion takes a whole buffer, however little it puts there.
    Whole,
    /// The next completion goes on in the buffer where the last one stopped.
    /// [`cqueue::buffer_more`](io_uring::cqueue::buffer_more) of the flags tells that more will come into it. Linux 6.12.
    #[cfg(kernel = "6.12")]
    Pieces,
}

/// Register the group `group` of buffers, for the kernel to pick from. Its ring has `entries` entries, a power of two and at most 32768.
///
/// Fill in a [`BufRingEntry`] for each free buffer and hand them over with [`BufRingEntry::publish_tail`].
///
/// # Safety
/// Until the group is unregistered or the ring closed, and what was started with it has ended:
/// - memory of the caller has room for `entries` entries and stays valid;
/// - so does each buffer that is handed over, until a completion gives it back.
#[cfg(kernel = "5.19")]
pub unsafe fn register_buf_ring(ring: &Handle, group: u16, entries: u16, memory: BufRingMemory, usage: BufRingUse) -> io::Result<()> {
    let (address, from) = match memory {
        BufRingMemory::Own(memory) => (memory.as_ptr().expose_provenance() as u64, 0),
        #[cfg(kernel = "6.4")]
        BufRingMemory::Kernel => (0, IOU_PBUF_RING_MMAP),
    };
    let how = match usage {
        BufRingUse::Whole => 0,
        #[cfg(kernel = "6.12")]
        BufRingUse::Pieces => IOU_PBUF_RING_INC,
    };
    // SAFETY: the caller's promise.
    ring.with_submitter(|submitter| unsafe { submitter.register_buf_ring_with_flags(address, entries, group, (from | how) as u16) })?
}

/// Where `mmap(2)` finds the ring of `group` that the kernel made.
#[cfg(kernel = "6.4")]
pub const fn buf_ring_offset(group: u16) -> libc::off_t {
    /// `IORING_OFF_PBUF_RING`.
    const START: libc::off_t = 0x8000_0000;
    /// `IORING_OFF_PBUF_SHIFT`.
    const SHIFT: u32 = 16;
    START | (group as libc::off_t) << SHIFT
}

/// Take the group `group` of buffers away.
#[cfg(kernel = "5.19")]
pub fn unregister_buf_ring(ring: &Handle, group: u16) -> io::Result<()> {
    ring.with_submitter(|submitter| submitter.unregister_buf_ring(group))?
}
