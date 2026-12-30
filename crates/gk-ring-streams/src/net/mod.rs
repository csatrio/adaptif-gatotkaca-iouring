//! The sockets of the standard library, on the ring: the same names, methods, results and errors.
//!
//! | Here | In the standard library |
//! |---|---|
//! | [`TcpListener`], [`TcpStream`], [`UdpSocket`] | [`std::net`] |
//! | [`UnixListener`], [`UnixStream`], [`UnixDatagram`] | [`std::os::unix::net`] |
//!
//! What can wait is `async` here and goes through the ring. What cannot, such as `local_addr`, `shutdown` or an option, is the
//! method of the standard library itself, called at once, and `bind` takes the same steps as there. So is `connect` of a socket for messages, which only notes the address.
//!
//! ```
//! # #[path = "../../../gk-ring-core/tests/common/mod.rs"] mod common;
//! use gk_ring_contracts::socket::SocketOptions;
//! use gk_ring_core::ring::Handle;
//! use gk_ring_streams::net::{TcpListener, TcpStream};
//!
//! async fn hello(ring: &Handle) -> std::io::Result<Vec<u8>> {
//!     let listener = TcpListener::bind(ring, "127.0.0.1:0", &SocketOptions::new())?;
//!     let client = TcpStream::connect(ring, listener.local_addr()?, &SocketOptions::new().tcp_nodelay(true)).await?;
//!     let (server, _address) = listener.accept().await?;
//!     client.write_all("hello").await.0?;
//!     let (count, buf) = server.read(Vec::with_capacity(4096)).await;
//!     assert_eq!(count?, buf.len());
//!     Ok(buf)
//! }
//! # let ring = gk_ring_scheduler::Scheduler::new(8)?;
//! # assert_eq!(common::block_on(&ring, hello(&ring))?, b"hello");
//! # Ok::<(), std::io::Error>(())
//! ```
//!
//! # What is different
//!
//! - What makes a socket takes the ring as its first argument, and it belongs to the thread of that ring.
//! - `bind` and `connect` take [`SocketOptions`] as their last argument, and set them before the socket is bound or connected: `reuse_port` needs that, for
//!   example. If one is refused, that is the error, and with several addresses the next one is tried. `SocketOptions::new()` changes nothing. What is
//!   made without an address (`pair`, `unbound`), and `connect` of a socket for messages, takes none: use [`SocketOptions::apply`] there.
//! - A buffer is handed over and comes back with the result, also after an error. What is received takes the place of what was in it, up to
//!   its whole room: hand in [`into_spare`](gk_ring_contracts::buf::IoBufMut::into_spare) to append, or
//!   [`into_slice_mut(..n)`](gk_ring_contracts::buf::IoBufMut::into_slice_mut) for a limit.
//! - [`Clone`] gives another handle of the same socket, for another task. `try_clone` duplicates the file descriptor, as in the standard
//!   library.
//! - The socket is closed when its last handle is gone, and what is in flight on it holds one: after a future was dropped, that is when the
//!   ring is next driven.
//! - A future that is dropped before it ended is cancelled. What it had received or accepted by then is lost, and nobody knows how much of
//!   a write was sent. For a limit of time use `set_read_timeout` and `set_write_timeout`, which lose nothing.
//! - A limit of time is one of the timers of the ring, which needs no slot. So it also ends an operation that waits for one, as every slot is
//!   held by others. It is over up to a tick later, the setting `timer_tick`, and never earlier.
//! - A read of zero bytes on a TCP stream that finds nothing before the time limit is over ends with `WouldBlock`, not with 0.
//! - An address given as a name is looked up as there, and that blocks the thread of the ring. Look names up elsewhere.
//! - A time limit and the non-blocking mode are noted here when they are set, as the kernel does not look at them for io_uring. So set them
//!   with the methods of these types or the options of `bind` and `connect`, not through the file descriptor.
//!
//! # As a stream of chunks
//!
//! [`Pool::recv`](crate::Pool::recv) takes each of these sockets, and then receives into buffers it shares, with one entry for all that comes:
//! the way for many connections. [`Pool::recv_from`](crate::Pool::recv_from) does the same for the messages of a [`UdpSocket`] or a
//! [`UnixDatagram`] and tells who sent each: the way for a server. The receives of the sockets themselves take one entry each, as the buffer
//! comes with the call. A pool does not look at the time limit or the non-blocking mode.
//!
//! # One entry for all connections
//!
//! With the setting [`accept_multishot`](gk_ring_contracts::builder::GkRingBuilder#structfield.accept_multishot) a [`TcpListener`] or
//! [`UnixListener`] accepts with one entry of the ring for all its connections. Its methods are the same. What is different:
//!
//! - It begins with the first `accept` and goes on by itself: up to
//!   [`accept_ahead`](gk_ring_contracts::builder::GkRingBuilder#structfield.accept_ahead) connections wait here for a task that takes them. So
//!   take them all with this listener. One that shares its port with other threads or processes keeps what it has accepted from them.
//! - Nothing is lost by dropping a future of `accept`, or by its time limit: the connection waits for the next one. Those that nobody took are
//!   closed with the listener.
//! - The kernel does not tell the address of the peer, so [`accept`](TcpListener::accept) asks for it with a system call, which
//!   [`incoming`](TcpListener::incoming) spares. A TCP connection that its peer has already reset has none any more, and is passed over.
//!
//! # One entry for all messages
//!
//! With the setting [`udp_recv_from_multishot`](gk_ring_contracts::builder::GkRingBuilder#structfield.udp_recv_from_multishot) a [`UdpSocket`]
//! receives with one entry of the ring for all its messages. Its methods are the same. What is different:
//!
//! - It begins with the first receive or peek and goes on by itself: up to
//!   [`udp_recv_from_ahead`](gk_ring_contracts::builder::GkRingBuilder#structfield.udp_recv_from_ahead) messages wait here. Nothing is lost by
//!   dropping a future of a receive, or by its time limit. What nobody took is lost with the socket.
//! - A message is copied to the buffer of the caller, and only that one can be too small for it.
//! - All receives and peeks of the socket, and of its clones, find what waits here. A [`Pool`](crate::Pool) or another process does not: so do
//!   not receive from one socket in both ways.
//! - An error of a connected socket is told by the next receive that finds no message here, or by `take_error`, never by a send.
//! - The entry keeps the socket open until the ring is next driven after the last handle is gone.
//! - The sockets of a ring share a group of buffers, with the highest number that is free: 65535, if no [`Pool`](crate::Pool) has it.
//! - In non-blocking mode a message can come before an earlier one, if the ring runs with another
//!   [`TaskRun`](gk_ring_contracts::builder::TaskRun) than `Deferred`.
//! - Without a free slot or buffer, while other operations wait for a slot, and always with `SqPoll`, a receive is an ordinary one, and so is one in non-blocking mode that finds nothing here.
//!   One that is dropped can then lose what it just received, as without the setting. It is the same with an `accept` that finds no free slot.
//!
//! # When the ring has no slot left
//!
//! Each of these entries takes a slot of the ring, also while no task accepts or receives. If an operation waits for a slot then, the entry is
//! stopped, and the next call starts it again: the setting
//! [`stop_idle_multishot`](gk_ring_contracts::builder::GkRingBuilder#structfield.stop_idle_multishot), on by default. What it brought waits here as
//! before, and the rest in the kernel. While a task waits for it, it is left alone.

mod accept;
mod feed;
mod make;
mod tcp;
mod udp;
mod unix;

use std::{
    cell::Cell,
    fmt,
    future::poll_fn,
    io,
    mem::{self, ManuallyDrop},
    net::SocketAddr,
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    pin::Pin,
    rc::Rc,
    task::Poll,
    time::Duration,
};

use gk_ring_contracts::{
    buf::{BufResult, IoBuf, IoBufMut},
    errors::RingError,
    socket::SocketOptions,
    target::{AsTarget, Target},
};
use gk_ring_core::{
    net::{self, Address},
    ring::{Handle, Op, Operation},
    with_target,
};
use gk_ring_timers::{Deadline, sleep_until};
use io_uring::{opcode, squeue::Entry};

pub use self::{
    tcp::{TcpIncoming, TcpListener, TcpStream},
    udp::UdpSocket,
    unix::{UnixDatagram, UnixIncoming, UnixListener, UnixStream},
};

/// A socket of the standard library and its ring. Each type of this module is one.
struct Socket<S>(Rc<Shared<S>>);

struct Shared<S> {
    ring: Handle,
    std: S,
    modes: Rc<Modes>,
}

/// What the kernel notes for the open socket, and so for all its descriptors: `try_clone` shares it.
struct Modes {
    /// `Duration::MAX`: no limit.
    read_limit: Cell<Duration>,
    write_limit: Cell<Duration>,
    non_blocking: Cell<bool>,
}

impl Modes {
    /// Those of a new socket.
    fn new() -> Rc<Self> {
        Self::limited(Duration::MAX, Duration::MAX)
    }

    fn limited(read: Duration, write: Duration) -> Rc<Self> {
        Rc::new(Self { read_limit: Cell::new(read), write_limit: Cell::new(write), non_blocking: Cell::new(false) })
    }
}

/// As the standard library tells a limit of time.
fn limit(told: Option<Duration>) -> Duration {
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
    fn new(ring: &Handle, std: S) -> Self {
        Self::with(ring, std, Modes::new())
    }

    fn with(ring: &Handle, std: S, modes: Rc<Modes>) -> Self {
        Self(Rc::new(Shared { ring: ring.clone(), std, modes }))
    }

    /// One that was just made with `options`, among which can be limits of time.
    fn made(ring: &Handle, std: S, options: &SocketOptions) -> io::Result<Self>
    where
        S: AsRawFd,
    {
        if options.is_empty() { Ok(Self::new(ring, std)) } else { Self::adopt(ring, std) }
    }

    /// One that can have been set up elsewhere.
    fn adopt(ring: &Handle, std: S) -> io::Result<Self>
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
    fn is_only_one(&self) -> bool {
        Rc::strong_count(&self.0) == 1
    }

    fn into_std(self) -> Result<S, Self> {
        // UNWRAP: does not panic. If this is not the only handle, it comes back as the error.
        Rc::try_unwrap(self.0).map(|shared| shared.std).map_err(Self)
    }
}

impl<S: AsRawFd + 'static> Socket<S> {
    fn non_blocking(&self) -> bool {
        self.0.modes.non_blocking.get()
    }

    /// Run a receive or send with the `flags` that the mode of the socket adds, and with its limit of time.
    async fn run<O: Operation<Output = BufResult<T, B>>, T, B>(
        &self,
        limit: &Cell<Duration>,
        flags: i32,
        start: impl FnOnce(&Handle, i32) -> Op<O>,
    ) -> BufResult<T, B> {
        self.run_until(Deadline::after(limit.get()), flags, start).await
    }

    /// The same, until `end`.
    async fn run_until<O: Operation<Output = BufResult<T, B>>, T, B>(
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
    async fn send_message<O: Operation<Output = BufResult<usize, B>>, B>(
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

    async fn recv<B: IoBufMut<By>, By: 'static>(&self, buf: B, flags: i32) -> BufResult<usize, B> {
        self.run(&self.0.modes.read_limit, flags, |ring, flags| net::recv(ring, self, buf, flags)).await
    }

    async fn recv_from<B: IoBufMut<By>, By: 'static>(&self, buf: B, flags: i32) -> BufResult<(usize, Address), B> {
        self.recv_from_until(self.read_end(), buf, flags).await
    }

    async fn recv_from_until<B: IoBufMut<By>, By: 'static>(&self, end: Deadline, buf: B, flags: i32) -> BufResult<(usize, Address), B> {
        self.run_until(end, flags, |ring, flags| net::recv_from(ring, self, buf, flags)).await
    }

    /// Without any room it is over at once, as `readv(2)` is, whatever the socket has to tell. The kernel would wait for something to come.
    async fn recv_vectored<B: IoBufMut<By>, By: 'static>(&self, mut bufs: Vec<B>) -> BufResult<usize, Vec<B>> {
        if bufs.iter_mut().take(MOST_PIECES).all(|buf| buf.bytes_total() == 0) {
            // SAFETY: that no byte is initialized is true of any memory.
            bufs.iter_mut().for_each(|buf| unsafe { buf.set_init(0) });
            return (Ok(0), bufs);
        }
        self.run(&self.0.modes.read_limit, 0, |ring, flags| net::recv_vectored(ring, self, bufs, flags)).await
    }

    async fn send<B: IoBuf<By>, By: 'static>(&self, buf: B, flags: i32) -> BufResult<usize, B> {
        self.run(&self.0.modes.write_limit, flags, |ring, flags| net::send(ring, self, buf, flags)).await
    }

    async fn send_one<B: IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
        self.send_message(buf, |ring, buf, flags| net::send(ring, self, buf, flags)).await
    }

    async fn send_to<B: IoBuf<By>, By: 'static>(&self, buf: B, address: &Address) -> BufResult<usize, B> {
        self.send_message(buf, |ring, buf, flags| net::send_to(ring, self, buf, address.clone(), flags)).await
    }

    /// Without any bytes it is over at once, as `writev(2)` is, also if nothing can be sent any more.
    async fn send_vectored<B: IoBuf<By>, By: 'static>(&self, bufs: Vec<B>, flags: i32) -> BufResult<usize, Vec<B>> {
        if bufs.iter().take(MOST_PIECES).all(|buf| buf.bytes_init() == 0) {
            return (Ok(0), bufs);
        }
        self.run(&self.0.modes.write_limit, flags, |ring, flags| net::send_vectored(ring, self, bufs, flags)).await
    }

    /// Until when a receive or an accept that begins now waits.
    fn read_end(&self) -> Deadline {
        Deadline::after(self.0.modes.read_limit.get())
    }

    /// Until when a send or a connect that begins now waits.
    fn write_end(&self) -> Deadline {
        Deadline::after(self.0.modes.write_limit.get())
    }

    /// Connect, and wait for it until `end`: the kernel limits `connect(2)` as it does a send.
    async fn connect(&self, end: Deadline, address: impl Into<Address>) -> io::Result<()> {
        let (result, stopped) = within(&self.0.ring, end, RingError::WouldBlock, |ring| net::connect(ring, self, address)).await;
        stopped.tell(result)
    }

    /// Accept a connection, as the type `T` of the standard library, and wait for it until `end`.
    async fn accept<T: From<OwnedFd>>(&self, end: Deadline) -> io::Result<(T, Address)> {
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
    async fn read_exact<B: IoBufMut<By> + IoBuf<By>, By: 'static>(&self, mut buf: B) -> BufResult<(), B> {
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

    async fn read_to_end(&self, mut buf: Vec<u8>) -> BufResult<usize, Vec<u8>> {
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

    async fn write_all<B: IoBuf<By>, By: 'static>(&self, mut buf: B) -> BufResult<(), B> {
        let (mut done, len) = (0, buf.bytes_init());
        while done < len {
            let part = match buf.into_slice(done..len) {
                Ok(part) => part,
                Err(error) => return (Err(RingError::InvalidArgument.into()), error.into_inner()),
            };
            let (result, part) = self.send(part, WHOLE).await;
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

// Errors of the standard library with a text of their own, which only it can make without the heap: so taken from there. The other arm of
// each is never reached.

/// For no address at all.
fn no_address() -> io::Error {
    match std::net::TcpStream::connect(&[][..] as &[SocketAddr]) {
        Err(error) => error,
        Ok(_) => RingError::InvalidArgument.into(),
    }
}

/// For a `read_exact` when the stream has ended.
fn ended() -> io::Error {
    match io::Read::read_exact(&mut io::empty(), &mut [0]) {
        Err(error) => error,
        Ok(()) => RingError::InvalidArgument.into(),
    }
}

/// For a `write_all` when nothing is taken.
fn nothing_taken() -> io::Error {
    match io::Write::write_all(&mut (&mut [][..]), &[0]) {
        Err(error) => error,
        Ok(()) => RingError::InvalidArgument.into(),
    }
}

fn is(error: &io::Error, errno: i32) -> bool {
    error.raw_os_error() == Some(errno)
}

/// Waits until a socket has room for what it sends. If it is connected, its peer has room too.
struct Room<S>(Socket<S>);

// SAFETY: the value holds the socket, and there is no pointer.
unsafe impl<S: AsRawFd + 'static> Operation for Room<S> {
    type Output = io::Result<()>;

    fn entry(&mut self) -> Entry {
        with_target!(self.0.target(), |fd| opcode::PollAdd::new(fd, libc::POLLOUT as u32).build())
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<()> {
        result.map(drop)
    }

    fn lost(self) -> Result<Self::Output, Self> {
        Ok(Err(RingError::Closed.into()))
    }
}

/// The address of a peer over IP.
fn ip(address: Address) -> io::Result<SocketAddr> {
    match address {
        Address::Ip(address) => Ok(address),
        _ => Err(RingError::InvalidArgument.into()),
    }
}

/// A socket for messages, each from an address of its own: [`UdpSocket`] and [`UnixDatagram`]. For [`Pool::recv_from`](crate::Pool::recv_from).
pub trait MessageSocket: AsTarget + Clone {
    /// Where a message comes from, as the methods of the socket tell it.
    type Address;

    /// The address that the kernel told. An error if it is none of this kind of socket.
    fn address(from: Address) -> io::Result<Self::Address>;
}

/// Whether an operation was stopped, and why.
enum Stopped {
    No,
    Because(io::Error),
}

impl Stopped {
    /// The result of the operation. That it was stopped is no reason of its own.
    fn tell<T>(self, result: io::Result<T>) -> io::Result<T> {
        match (self, result) {
            // A worker of the kernel that waited in it ends with `EINTR`.
            (Self::Because(why), Err(error)) if is(&error, libc::ECANCELED) || is(&error, libc::EINTR) => Err(why),
            (_, result) => result,
        }
    }
}

/// Run an operation, and stop it at `end`, because of `why`. It then still tells what it did: a receive can be done just before
/// it is stopped, and a send can have sent a part.
///
/// The timer is one of the ring's own, which takes no slot, and the limit counts from the call: so it also ends the wait for a slot. A linked
/// timeout of the kernel would be a chain, which cannot wait for one.
async fn within<O: Operation>(ring: &Handle, end: Deadline, why: RingError, start: impl FnOnce(&Handle) -> Op<O>) -> (O::Output, Stopped) {
    if end == Deadline::Never {
        return (start(ring).await, Stopped::No);
    }
    let mut timer = sleep_until(ring, end);
    let mut operation = start(ring);
    let mut stopped = Stopped::No;
    poll_fn(|cx| {
        loop {
            if let Poll::Ready(output) = Pin::new(&mut operation).poll(cx) {
                return Poll::Ready((output, mem::replace(&mut stopped, Stopped::No)));
            }
            if let Stopped::Because(_) = stopped {
                return Poll::Pending;
            }
            match Pin::new(&mut timer).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(error)) => stopped = Stopped::Because(error),
                Poll::Ready(Ok(())) => stopped = Stopped::Because(why.into()),
            }
            // And look again: one that waited for a slot is over now.
            operation.cancel();
        }
    })
    .await
}

impl<S: fmt::Debug> fmt::Debug for Socket<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.std.fmt(f)
    }
}

/// Methods that are those of the standard library.
macro_rules! as_std {
    ($std:ty: $($name:ident($($arg:ident: $ty:ty),*) -> $ok:ty;)*) => {$(
        #[doc = concat!("The method [`", stringify!($name), "`](", stringify!($std), "::", stringify!($name), ") of the standard library.")]
        pub fn $name(&self, $($arg: $ty),*) -> std::io::Result<$ok> {
            self.0.0.std.$name($($arg),*)
        }
    )*};
}

/// The way from and to the standard library, for a type that is nothing but its socket.
macro_rules! plain {
    ($name:ident, $std:ty) => {
        impl $name {
            as_std! { $std: take_error() -> Option<std::io::Error>; }

            /// Take over a socket of the standard library.
            pub fn from_std(ring: &gk_ring_core::ring::Handle, socket: $std) -> std::io::Result<Self> {
                $crate::net::Socket::adopt(ring, socket).map(Self)
            }

            /// The socket of the standard library, or this handle again if it is not the only one: another holder, or an operation in
            /// flight, still needs it.
            pub fn into_std(self) -> Result<$std, Self> {
                self.0.into_std().map_err(Self)
            }

            /// Another file descriptor for the same socket, as in the standard library. They share its time limits and modes. For
            /// another handle [`Clone`] is enough, and costs no system call.
            pub fn try_clone(&self) -> std::io::Result<Self> {
                let shared = &self.0.0;
                Ok(Self($crate::net::Socket::with(&shared.ring, shared.std.try_clone()?, shared.modes.clone())))
            }
        }
    };
}

/// What every type has: `$name` around the type `$std`.
macro_rules! socket {
    ($name:ident, $std:ty, $address:ty) => {
        impl $name {
            /// Whether what would have to wait fails with `WouldBlock` instead, as in the standard library. Not what a socket needs to
            /// be used with a ring: nothing here blocks the thread.
            pub fn set_nonblocking(&self, nonblocking: bool) -> std::io::Result<()> {
                self.0.0.std.set_nonblocking(nonblocking)?;
                self.0.0.modes.non_blocking.set(nonblocking);
                Ok(())
            }

            as_std! { $std: local_addr() -> $address; }
        }

        /// Another handle of the same socket.
        impl Clone for $name {
            fn clone(&self) -> Self {
                Self(self.0.clone())
            }
        }

        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                self.0.fmt(f)
            }
        }

        // SAFETY: that of `Socket`.
        unsafe impl gk_ring_contracts::target::AsTarget for $name {
            fn target(&self) -> gk_ring_contracts::target::Target {
                self.0.target()
            }
        }

        impl std::os::fd::AsFd for $name {
            fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
                self.0.0.std.as_fd()
            }
        }

        impl std::os::fd::AsRawFd for $name {
            fn as_raw_fd(&self) -> std::os::fd::RawFd {
                self.0.0.std.as_raw_fd()
            }
        }
    };
}

/// As `plain`, for a socket with a feed: `$setting` turns it on, `$brought` is what it brings and `$take` the method that takes it.
macro_rules! fed {
    ($name:ident, $std:ty, $setting:literal, $brought:literal, $take:literal) => {
        impl $name {
            /// Take over a socket of the standard library.
            pub fn from_std(ring: &gk_ring_core::ring::Handle, socket: $std) -> std::io::Result<Self> {
                $crate::net::Socket::adopt(ring, $crate::net::feed::Fed::new(ring, socket)).map(Self)
            }

            /// The socket of the standard library, or this handle again if it is not the only one: another holder, or an operation in
            /// flight, still needs it.
            ///
            #[doc = concat!("With `", $setting, "` it also comes back while that entry runs, which this stops, and while ", $brought, " wait that")]
            #[doc = concat!("it brought, or an error that is kept for the next call. So drive the ring, take those with [`", $take, "`](Self::", $take, ") in")]
            /// non-blocking mode, and try again.
            pub fn into_std(self) -> Result<$std, Self> {
                self.0.into_unfed().map_err(Self)
            }

            /// Another file descriptor for the same socket, as in the standard library. They share its time limits and modes, and the
            #[doc = concat!($brought, " that `", $setting, "` brought. For another handle [`Clone`] is enough, and costs no system call.")]
            pub fn try_clone(&self) -> std::io::Result<Self> {
                self.0.try_clone().map(Self)
            }

            #[doc = concat!("The method [`take_error`](", stringify!($std), "::take_error) of the standard library. An error that `", $setting, "` brought and")]
            /// that waits for the next call is taken first.
            pub fn take_error(&self) -> std::io::Result<Option<std::io::Error>> {
                match self.0.0.std.kept_error() {
                    Some(error) => Ok(Some(error)),
                    None => self.0.0.std.take_error(),
                }
            }
        }
    };
}

/// What all but the listeners have: limits of time.
macro_rules! limited {
    ($name:ident, $std:ty, $address:ty) => {
        impl $name {
            /// How long a receive waits, `None` for as long as it takes: after that it ends with `WouldBlock`, as in the standard library,
            /// and nothing that came is lost. Zero is an error. It counts from the first poll, for what starts after this call.
            pub fn set_read_timeout(&self, limit: Option<std::time::Duration>) -> std::io::Result<()> {
                self.0.0.std.set_read_timeout(limit)?;
                // As the kernel rounded it.
                self.0.0.modes.read_limit.set($crate::net::limit(self.0.0.std.read_timeout()?));
                Ok(())
            }

            /// The same for a send. One that sent a part by then tells how much.
            pub fn set_write_timeout(&self, limit: Option<std::time::Duration>) -> std::io::Result<()> {
                self.0.0.std.set_write_timeout(limit)?;
                self.0.0.modes.write_limit.set($crate::net::limit(self.0.0.std.write_timeout()?));
                Ok(())
            }

            as_std! { $std:
                read_timeout() -> Option<std::time::Duration>;
                write_timeout() -> Option<std::time::Duration>;
                peer_addr() -> $address;
            }
        }
    };
}

/// The methods of `Read` and `Write`, for a stream of bytes.
macro_rules! stream {
    ($name:ident) => {
        impl $name {
            /// Receive what is there, or wait for something, as `Read::read`. Returns how many bytes came, 0 once the peer has ended the
            /// stream. A buffer without room gives 0 too.
            pub async fn read<B: IoBufMut<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
                self.0.recv(buf, 0).await
            }

            /// As [`read`](Self::read) into several buffers, each after the one before is full, as `Read::read_vectored`. Those that nothing
            /// came for are empty then.
            pub async fn read_vectored<B: IoBufMut<By>, By: 'static>(&self, bufs: Vec<B>) -> BufResult<usize, Vec<B>> {
                self.0.recv_vectored(bufs).await
            }

            /// Fill the whole room of `buf`, as `Read::read_exact`. If the stream ends before, that is the error `UnexpectedEof`. What came
            /// before an error is in the buffer.
            ///
            /// A `Vec` or `BytesMut` can have more room than it was asked for: say how much with `buf.into_slice_mut(..n)`.
            pub async fn read_exact<B: IoBufMut<By> + IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<(), B> {
                self.0.read_exact(buf).await
            }

            /// Append all that comes until the stream ends, as `Read::read_to_end`. Returns how much that was. What came before an error is
            /// in the buffer.
            pub async fn read_to_end(&self, buf: Vec<u8>) -> BufResult<usize, Vec<u8>> {
                self.0.read_to_end(buf).await
            }

            /// Send the bytes of `buf`, as `Write::write`. Returns how many were taken: all, unless an error or the time limit came between,
            /// or the socket is in non-blocking mode.
            pub async fn write<B: IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
                self.0.send(buf, $crate::net::WHOLE).await
            }

            /// As [`write`](Self::write), from several buffers one after the other, as `Write::write_vectored`.
            pub async fn write_vectored<B: IoBuf<By>, By: 'static>(&self, bufs: Vec<B>) -> BufResult<usize, Vec<B>> {
                self.0.send_vectored(bufs, $crate::net::WHOLE).await
            }

            /// Send all bytes of `buf`, as `Write::write_all`. After an error nothing tells how many were taken.
            pub async fn write_all<B: IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<(), B> {
                self.0.write_all(buf).await
            }
        }
    };
}

use {as_std, fed, limited, plain, socket, stream};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_operation_that_was_stopped_ends_for_that_reason() {
        let because = || Stopped::Because(RingError::WouldBlock.into());
        let told =
            |stopped: Stopped, errno| stopped.tell::<()>(Err(io::Error::from_raw_os_error(errno))).map_err(|error| error.raw_os_error());
        for errno in [libc::ECANCELED, libc::EINTR] {
            assert_eq!(told(because(), errno), Err(Some(libc::EAGAIN)));
            assert_eq!(told(Stopped::No, errno), Err(Some(errno)));
        }
        assert_eq!(told(because(), libc::ECONNRESET), Err(Some(libc::ECONNRESET)), "an error of its own counts");
        assert!(matches!(because().tell(Ok(7)), Ok(7)), "and so does what it did");
    }

    #[test]
    fn the_errors_of_the_standard_library_are_those_it_has() {
        let seen = [no_address(), ended(), nothing_taken()].map(|error| (error.kind(), error.to_string()));
        let said = |kind, text: &str| (kind, text.to_owned());
        assert_eq!(
            seen,
            [
                said(io::ErrorKind::InvalidInput, "could not resolve to any addresses"),
                said(io::ErrorKind::UnexpectedEof, "failed to fill whole buffer"),
                said(io::ErrorKind::WriteZero, "failed to write whole buffer"),
            ]
        );
    }
}
