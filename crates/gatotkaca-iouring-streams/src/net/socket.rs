//! The socket shared by the types of `net`: its ring, its modes and its methods.

use std::{
    cell::Cell,
    fmt, io,
    mem::ManuallyDrop,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    rc::Rc,
    time::Duration,
};

use gatotkaca_iouring_contracts::{
    buf::{BufResult, IoBuf, IoBufMut},
    errors::RingError,
    socket::SocketOptions,
    target::{AsTarget, Target},
};
use gatotkaca_iouring_core::{
    net::{self, Address},
    ring::{Handle, Op, Operation},
};
use gatotkaca_iouring_scheduler::timers::{Deadline, sleep_until};

use super::errors::{ended, nothing_taken};
use super::stop::{Room, within};

/// A socket of the standard library and its ring. Each type of this module is one.
pub(super) struct Socket<S>(pub(super) Rc<Shared<S>>);

pub(super) struct Shared<S> {
    pub(super) ring: Handle,
    pub(super) std: S,
    pub(super) modes: Rc<Modes>,
}

/// What the kernel notes for the open socket, and so for all its descriptors: `try_clone` shares it.
pub(super) struct Modes {
    /// `Duration::MAX`: no limit.
    pub(super) read_limit: Cell<Duration>,
    pub(super) write_limit: Cell<Duration>,
    pub(super) non_blocking: Cell<bool>,
}

impl Modes {
    /// Those of a new socket.
    pub(super) fn new() -> Rc<Self> {
        Self::limited(Duration::MAX, Duration::MAX)
    }

    pub(super) fn limited(read: Duration, write: Duration) -> Rc<Self> {
        Rc::new(Self { read_limit: Cell::new(read), write_limit: Cell::new(write), non_blocking: Cell::new(false) })
    }
}

/// As the standard library tells a limit of time.
pub(super) fn limit(told: Option<Duration>) -> Duration {
    // UNWRAP: does not panic. Without a limit it is the longest time.
    told.unwrap_or(Duration::MAX)
}

impl<S> Clone for Socket<S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

// SAFETY: the value holds the open socket, which nothing here replaces.
unsafe impl<S: AsRawFd + 'static> AsTarget for Socket<S> {
    fn target(&self) -> Target {
        Target::Fd(self.0.std.as_raw_fd())
    }
}

impl<S> Socket<S> {
    /// One that was just made.
    pub(super) fn new(ring: &Handle, std: S) -> Self {
        Self::with(ring, std, Modes::new())
    }

    pub(super) fn with(ring: &Handle, std: S, modes: Rc<Modes>) -> Self {
        Self(Rc::new(Shared { ring: ring.clone(), std, modes }))
    }

    /// One that was just made with `options`, among which can be limits of time.
    pub(super) fn made(ring: &Handle, std: S, options: &SocketOptions) -> io::Result<Self>
    where
        S: AsRawFd,
    {
        if options.is_empty() { Ok(Self::new(ring, std)) } else { Self::adopt(ring, std) }
    }

    /// One that can have been set up elsewhere.
    pub(super) fn adopt(ring: &Handle, std: S) -> io::Result<Self>
    where
        S: AsRawFd,
    {
        // SAFETY: a plain call on an open file.
        let flags = unsafe { libc::fcntl(std.as_raw_fd(), libc::F_GETFL) };
        if flags < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: it is open, and stays so: what is made here never closes it. Of every socket these methods ask the same.
        let any = ManuallyDrop::new(unsafe { std::net::TcpStream::from_raw_fd(std.as_raw_fd()) });
        let modes = Modes::limited(limit(any.read_timeout()?), limit(any.write_timeout()?));
        modes.non_blocking.set(flags & libc::O_NONBLOCK != 0);
        Ok(Self::with(ring, std, modes))
    }

    /// Whether there is no other handle, and nothing in flight that holds one.
    pub(super) fn is_only_one(&self) -> bool {
        Rc::strong_count(&self.0) == 1
    }

    pub(super) fn into_std(self) -> Result<S, Self> {
        // UNWRAP: does not panic. If this is not the only handle, it comes back as the error.
        Rc::try_unwrap(self.0).map(|shared| shared.std).map_err(Self)
    }
}

impl<S: AsRawFd + 'static> Socket<S> {
    pub(super) fn non_blocking(&self) -> bool {
        self.0.modes.non_blocking.get()
    }

    /// Run a receive or send with the `flags` that the mode of the socket adds, until `end`.
    pub(super) async fn run<O: Operation<Output = BufResult<T, B>>, T, B>(
        &self,
        end: Deadline,
        flags: i32,
        start: impl FnOnce(&Handle, i32) -> Op<O>,
    ) -> BufResult<T, B> {
        let ring = &self.0.ring;
        if self.non_blocking() {
            return start(ring, flags | libc::MSG_DONTWAIT).await;
        }
        let ((result, buf), stopped) = within(ring, end, RingError::WouldBlock, |ring| start(ring, flags)).await;
        (stopped.tell(result), buf)
    }

    /// Run a send of one message, with the limit of time. `start` is called with a flag to send with.
    ///
    /// The send itself never waits: if a Unix socket finds the queue of its peer full, the kernel (Linux 7.0) has already copied the
    /// message, has nothing left when it tries again, and sends an empty one. So the waiting is done here, and each try is a new one.
    pub(super) async fn send_message<O: Operation<Output = BufResult<usize, B>>, B>(
        &self,
        mut buf: B,
        start: impl Fn(&Handle, B, i32) -> Op<O>,
    ) -> BufResult<usize, B> {
        let (ring, end) = (&self.0.ring, self.write_end());
        let mut looked = false;
        loop {
            let (result, back) = start(ring, buf, libc::MSG_DONTWAIT).await;
            buf = back;
            match result {
                Err(error) if error.raw_os_error() == Some(libc::EAGAIN) && !self.non_blocking() => {}
                result => return (result, buf),
            }
            if end.is_over() {
                return (Err(RingError::WouldBlock.into()), buf);
            }
            let waited = if looked {
                // The socket has room, and still it did not fit: a peer that this one is not connected to is full. Nothing tells of that.
                let pause = Deadline::after(ring.settings().send_retry).min(end);
                sleep_until(ring, pause).await
            } else {
                let (result, stopped) = within(ring, end, RingError::WouldBlock, |ring| ring.start(Room(self.clone()))).await;
                stopped.tell(result)
            };
            if let Err(error) = waited {
                return (Err(error), buf);
            }
            looked = !looked;
        }
    }

    pub(super) async fn recv<B: IoBufMut<By>, By: 'static>(&self, buf: B, flags: i32) -> BufResult<usize, B> {
        self.run(self.read_end(), flags, |ring, flags| net::recv(ring, self, buf, flags)).await
    }

    pub(super) async fn recv_from_until<B: IoBufMut<By>, By: 'static>(
        &self,
        end: Deadline,
        buf: B,
        flags: i32,
    ) -> BufResult<(usize, Address), B> {
        self.run(end, flags, |ring, flags| net::recv_from(ring, self, buf, flags)).await
    }

    /// Without any room it is over at once, as `readv(2)` is, whatever the socket has to tell. The kernel would wait for something to come.
    pub(super) async fn recv_vectored<B: IoBufMut<By>, By: 'static>(&self, mut bufs: Vec<B>) -> BufResult<usize, Vec<B>> {
        if bufs.iter_mut().take(MOST_PIECES).all(|buf| buf.bytes_total() == 0) {
            // SAFETY: that no byte is initialized is true of any memory.
            bufs.iter_mut().for_each(|buf| unsafe { buf.set_init(0) });
            return (Ok(0), bufs);
        }
        self.run(self.read_end(), 0, |ring, flags| net::recv_vectored(ring, self, bufs, flags)).await
    }

    pub(super) async fn send<B: IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
        self.run(self.write_end(), WHOLE, |ring, flags| net::send(ring, self, buf, flags)).await
    }

    pub(super) async fn send_one<B: IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
        self.send_message(buf, |ring, buf, flags| net::send(ring, self, buf, flags)).await
    }

    pub(super) async fn send_to<B: IoBuf<By>, By: 'static>(&self, buf: B, address: &Address) -> BufResult<usize, B> {
        self.send_message(buf, |ring, buf, flags| net::send_to(ring, self, buf, address.clone(), flags)).await
    }

    /// Without any bytes it is over at once, as `writev(2)` is, also if nothing can be sent any more.
    pub(super) async fn send_vectored<B: IoBuf<By>, By: 'static>(&self, bufs: Vec<B>) -> BufResult<usize, Vec<B>> {
        if bufs.iter().take(MOST_PIECES).all(|buf| buf.bytes_init() == 0) {
            return (Ok(0), bufs);
        }
        self.run(self.write_end(), WHOLE, |ring, flags| net::send_vectored(ring, self, bufs, flags)).await
    }

    /// Until when a receive or an accept that begins now waits.
    pub(super) fn read_end(&self) -> Deadline {
        Deadline::after(self.0.modes.read_limit.get())
    }

    /// Until when a send or a connect that begins now waits.
    pub(super) fn write_end(&self) -> Deadline {
        Deadline::after(self.0.modes.write_limit.get())
    }

    /// Connect, and wait for it until `end`: the kernel limits `connect(2)` as it does a send.
    pub(super) async fn connect(&self, end: Deadline, address: impl Into<Address>) -> io::Result<()> {
        let (result, stopped) = within(&self.0.ring, end, RingError::WouldBlock, |ring| net::connect(ring, self, address)).await;
        stopped.tell(result)
    }

    /// Accept a connection, as the type `T` of the standard library, and wait for it until `end`.
    pub(super) async fn accept<T: From<OwnedFd>>(&self, end: Deadline) -> io::Result<(T, Address)> {
        loop {
            let (result, stopped) = within(&self.0.ring, end, RingError::WouldBlock, |ring| net::accept(ring, self, 0)).await;
            match stopped.tell(result) {
                Ok((fd, peer)) => {
                    // The handle is new, and so the only one.
                    let fd = fd.try_into_owned().map_err(|_| RingError::InvalidArgument)?;
                    return Ok((fd.into(), peer));
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error),
            }
        }
    }
}

/// How many buffers the kernel looks at.
const MOST_PIECES: usize = libc::UIO_MAXIOV as usize;

/// The flag that makes a write what it is with `write(2)`, which waits until all is taken: io_uring would tell at once what fitted.
const WHOLE: i32 = libc::MSG_WAITALL;

/// The methods of a stream of bytes.
impl<S: AsRawFd + 'static> Socket<S> {
    pub(super) async fn read_exact<B: IoBufMut<By> + IoBuf<By>, By: 'static>(&self, mut buf: B) -> BufResult<(), B> {
        let (mut done, room) = (0, buf.bytes_total());
        while done < room {
            let part = match buf.into_slice_mut(done..room) {
                Ok(part) => part,
                Err(error) => return (Err(RingError::InvalidArgument.into()), error.into_inner()),
            };
            let (result, part) = self.recv(part, 0).await;
            buf = part.into_inner();
            match result {
                Ok(0) => return (Err(ended()), buf),
                Ok(n) => done += n,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return (Err(error), buf),
            }
        }
        (Ok(()), buf)
    }

    pub(super) async fn read_to_end(&self, mut buf: Vec<u8>) -> BufResult<usize, Vec<u8>> {
        let before = buf.len();
        loop {
            if buf.capacity() == buf.len() {
                // As much as a chunk of a pool has. A `Vec` at least doubles.
                buf.reserve(self.0.ring.settings().pool_buffer_size.max(1) as usize);
            }
            let (result, spare) = self.recv(buf.into_spare(), 0).await;
            buf = spare.into_inner();
            match result {
                Ok(0) => return (Ok(buf.len() - before), buf),
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return (Err(error), buf),
            }
        }
    }

    pub(super) async fn write_all<B: IoBuf<By>, By: 'static>(&self, mut buf: B) -> BufResult<(), B> {
        let (mut done, len) = (0, buf.bytes_init());
        while done < len {
            let part = match buf.into_slice(done..len) {
                Ok(part) => part,
                Err(error) => return (Err(RingError::InvalidArgument.into()), error.into_inner()),
            };
            let (result, part) = self.send(part).await;
            buf = part.into_inner();
            match result {
                Ok(0) => return (Err(nothing_taken()), buf),
                Ok(n) => done += n,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return (Err(error), buf),
            }
        }
        (Ok(()), buf)
    }
}

impl<S: fmt::Debug> fmt::Debug for Socket<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.std.fmt(f)
    }
}
