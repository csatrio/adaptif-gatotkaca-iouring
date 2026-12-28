//! The one place where the thread of the timers waits.

use std::{
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    ptr,
    time::Duration,
};

/// Waits for a time or for a notification, with one system call. Like the `Poller` of the crate `polling`, but the time goes to
/// `epoll_pwait2(2)` as it is: that one sets a timer in a file of its own for each wait, with three system calls more.
pub(crate) struct Poller {
    epoll: OwnedFd,
    event: OwnedFd,
}

impl Poller {
    pub(crate) fn new() -> io::Result<Self> {
        // SAFETY: plain calls. Each descriptor was just made, and nobody else has it.
        let (epoll, event) = unsafe {
            let epoll = OwnedFd::from_raw_fd(checked(libc::epoll_create1(libc::EPOLL_CLOEXEC))?);
            (epoll, OwnedFd::from_raw_fd(checked(libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK))?))
        };
        // At the edge: each notification counts once, and nobody has to read it.
        let mut interest = libc::epoll_event { events: (libc::EPOLLIN | libc::EPOLLET) as u32, u64: 0 };
        // SAFETY: both are open, and the kernel only reads the event, during the call.
        checked(unsafe { libc::epoll_ctl(epoll.as_raw_fd(), libc::EPOLL_CTL_ADD, event.as_raw_fd(), &raw mut interest) })?;
        let this = Self { epoll, event };
        // Whether the kernel has the call and lets this process use it is known from here on.
        this.wait(Duration::ZERO)?;
        Ok(this)
    }

    /// Sleep until `time` is over or somebody notified since the last call: `Duration::MAX` is no limit. It can end early.
    pub(crate) fn wait(&self, time: Duration) -> io::Result<()> {
        let mut event = libc::epoll_event { events: 0, u64: 0 };
        // The kernel counts the seconds with a sign. Longer than that is for ever.
        let limit = libc::time_t::try_from(time.as_secs()).map(|tv_sec| libc::timespec { tv_sec, tv_nsec: time.subsec_nanos().into() });
        let limit = limit.as_ref().map_or(ptr::null(), ptr::from_ref);
        // SAFETY: room for one event, and a time that lives as long as the call, or none. No set of signals.
        let found = unsafe {
            libc::syscall(libc::SYS_epoll_pwait2, self.epoll.as_raw_fd(), &raw mut event, 1, limit, ptr::null::<libc::sigset_t>(), 0_usize)
        };
        match found {
            0.. => Ok(()),
            _ => match io::Error::last_os_error() {
                error if error.kind() == io::ErrorKind::Interrupted => Ok(()),
                error => Err(error),
            },
        }
    }

    /// End the sleep of the thread, or the next one if it is awake.
    pub(crate) fn notify(&self) {
        let one = 1_u64;
        // It cannot fail: the counter has room for 2^64 of them.
        // SAFETY: the descriptor is open, and eight bytes are read.
        unsafe { libc::write(self.event.as_raw_fd(), (&raw const one).cast(), size_of::<u64>()) };
    }
}

fn checked(result: i32) -> io::Result<i32> {
    if result < 0 { Err(io::Error::last_os_error()) } else { Ok(result) }
}

#[cfg(all(test, not(miri)))] // Miri does not know the call.
mod tests {
    use std::time::Instant;

    use super::*;

    #[test]
    fn it_waits_for_a_time_or_a_notification() -> io::Result<()> {
        let poller = Poller::new()?;
        let slept = |time| {
            let start = Instant::now();
            poller.wait(time).map(|()| start.elapsed())
        };
        let (short, long) = (Duration::from_micros(300), Duration::from_secs(20));
        assert!((short..long).contains(&slept(short)?), "less than a millisecond is no less exact");
        // Several before the sleep are one.
        poller.notify();
        poller.notify();
        for time in [Duration::MAX, Duration::from_secs(u64::MAX / 2)] {
            assert!(slept(time)? < long);
            assert!(slept(short)? >= short, "it is used up");
            poller.notify();
        }
        Ok(())
    }
}
