//! Trying a submit again, waiting for room, and treating a signal as no error.

use std::io;

use gatotkaca_iouring_contracts::work::Steps;

/// Hand the queued entries to the kernel, without waiting. If it has no room (`EBUSY`) or memory (`EAGAIN`), reap and try again,
/// for as long as that brings something.
pub(crate) fn submit_all(ring: &(impl Steps + ?Sized)) -> io::Result<()> {
    loop {
        match ring.submit() {
            Err(error) if is_out_of_room(&error) => {
                if ring.reap() == 0 {
                    return Err(error);
                }
            }
            result => return unless_signal(result),
        }
    }
}

/// Wait until the thread of the kernel took so much off the queue that `entries` more fit. It takes all that is there, so this ends; if
/// there is no thread any more, the submit fails.
pub(crate) fn wait_for_room(ring: &dyn Steps, entries: usize) -> io::Result<()> {
    loop {
        submit_all(ring)?;
        match ring.room() {
            room if room >= entries => return Ok(()),
            0 => unless_signal(ring.wait_for_room())?,
            // The kernel tells only when a full queue has room again. This one is just being worked on.
            _ => std::thread::yield_now(),
        }
    }
}

/// A signal is no error: what the kernel did not take stays queued, for the next time.
pub(crate) fn unless_signal(result: io::Result<()>) -> io::Result<()> {
    match result {
        Err(error) if error.kind() == io::ErrorKind::Interrupted => Ok(()),
        result => result,
    }
}

/// Whether the kernel took nothing for want of memory (`EAGAIN`) or of room for completions (`EBUSY`).
pub(crate) fn is_out_of_room(error: &io::Error) -> bool {
    matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::ResourceBusy)
}
