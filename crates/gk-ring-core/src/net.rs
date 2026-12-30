//! Operations on sockets. Each function starts one and returns its future.
//!
//! They are ordinary [`Operation`]s: this module uses nothing of the ring that another crate could not. A socket is made
//! with the standard library (`TcpListener::bind`) or with `socket(2)`, and handed to [`SharedFd::new`]. Sockets that behave like those of
//! the standard library are in the crate `gk-ring-streams`, built on these operations.
//!
//! An operation waits also on a socket in non-blocking mode, and whatever `SO_RCVTIMEO` and `SO_SNDTIMEO` say: the kernel does not look at
//! them for io_uring (seen on Linux 7.0). The flag `MSG_DONTWAIT` makes a send or receive fail with `EAGAIN` instead of waiting. Several
//! sends, or several receives, at once on one stream have no order among them.
//!
//! A send on a Unix socket for messages must not wait: if it finds the queue of the receiver full, the kernel sends an empty message once
//! there is room, and tells 0 (Linux 7.0, `docs/KERNEL_BUG.md`). Use `MSG_DONTWAIT` there and try again after `EAGAIN`, as `UnixDatagram` of
//! `gk-ring-streams` does.

use std::{
    ffi::OsStr,
    io,
    marker::PhantomData,
    mem,
    net::{Ipv4Addr, Ipv6Addr, SocketAddrV4, SocketAddrV6},
    os::{
        linux::net::SocketAddrExt,
        unix::{ffi::OsStrExt, net::SocketAddr as UnixAddress},
    },
};

use gk_ring_contracts::{
    buf::{BufResult, IoBuf, IoBufMut},
    errors::RingError,
    target::AsTarget,
};
use io_uring::{opcode, squeue::Entry};

use crate::{
    entry_len,
    ring::{Handle, Op, Operation, SharedFd, opened},
    with_safety, with_target,
};

/// The kernel may count bytes that it did not write (with `MSG_TRUNC`, and it drops them on a TCP stream), and `set_init` must not make
/// memory readable that nobody wrote: so it is written here before.
fn prepare<B: IoBufMut<By>, By: 'static>(buf: &mut B, flags: i32) {
    if flags & libc::MSG_TRUNC != 0 {
        // SAFETY: `IoBufMut` promises that much writable memory.
        unsafe { buf.write_ptr().write_bytes(0, buf.bytes_total()) };
    }
}

/// Tell `buf` that the first of `n` bytes are in it, as many as fit. Returns how many are left for the next buffer.
///
/// # Safety
/// The kernel wrote them, or `prepare` did.
unsafe fn received<B: IoBufMut<By>, By: 'static>(buf: &mut B, n: usize) -> usize {
    let here = n.min(buf.bytes_total());
    // SAFETY: the caller's promise.
    unsafe { buf.set_init(here) };
    n - here
}

/// The operation of [`recv`].
pub struct Recv<F, B, By = ()> {
    socket: F,
    buf: B,
    flags: i32,
    /// Whose implementation of the buffer trait is used.
    by: PhantomData<fn() -> By>,
}

/// Receive into `buf`, from its start and up to its room, like `recv(2)`. `flags` are `MSG_*` flags.
///
/// Returns how many bytes came, 0 when a stream has ended. Then `buf` holds exactly those. With `MSG_TRUNC` the number can
/// be larger than the buffer, which is then full.
pub fn recv<F: AsTarget + Clone, B: IoBufMut<By>, By: 'static>(ring: &Handle, socket: &F, mut buf: B, flags: i32) -> Op<Recv<F, B, By>> {
    prepare(&mut buf, flags);
    ring.start(Recv { socket: socket.clone(), buf, flags, by: PhantomData })
}

// SAFETY: `IoBufMut` promises that the memory stays in place while the value lives; the value holds the socket.
unsafe impl<F: AsTarget, B: IoBufMut<By>, By: 'static> Operation for Recv<F, B, By> {
    type Output = BufResult<usize, B>;

    fn entry(&mut self) -> Entry {
        let (ptr, len) = (self.buf.write_ptr(), entry_len(self.buf.bytes_total()));
        with_target!(self.socket.target(), |fd| opcode::Recv::new(fd, ptr, len).flags(self.flags).build())
    }

    fn complete(mut self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        let result = result.map(|n| n as usize);
        if let Ok(n) = result {
            // SAFETY: the kernel says so, and `recv` prepared the buffer.
            unsafe { received(&mut self.buf, n) };
        }
        (result, self.buf)
    }
}

/// The operation of [`send`].
pub struct Send<F, B, By = ()> {
    socket: F,
    buf: B,
    flags: i32,
    /// Whose implementation of the buffer trait is used.
    by: PhantomData<fn() -> By>,
}

/// Send the initialized bytes of `buf`, like `send(2)`. `flags` are `MSG_*` flags; `MSG_NOSIGNAL` is added, so a connection
/// that is gone is the error `EPIPE` and never a signal, unless the setting
/// [`send_no_signal`](gk_ring_contracts::builder::GkRingBuilder#structfield.send_no_signal) is off.
///
/// Returns how many bytes were taken, which can be fewer than there are.
pub fn send<F: AsTarget + Clone, B: IoBuf<By>, By: 'static>(ring: &Handle, socket: &F, buf: B, flags: i32) -> Op<Send<F, B, By>> {
    let flags = with_safety(flags, libc::MSG_NOSIGNAL, ring.settings().send_no_signal);
    ring.start(Send { socket: socket.clone(), buf, flags, by: PhantomData })
}

// SAFETY: `IoBuf` promises that the memory stays in place while the value lives; the value holds the socket.
unsafe impl<F: AsTarget, B: IoBuf<By>, By: 'static> Operation for Send<F, B, By> {
    type Output = BufResult<usize, B>;

    fn entry(&mut self) -> Entry {
        let (ptr, len) = (self.buf.read_ptr(), entry_len(self.buf.bytes_init()));
        with_target!(self.socket.target(), |fd| opcode::Send::new(fd, ptr, len).flags(self.flags).build())
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        (result.map(|n| n as usize), self.buf)
    }
}

/// The address of a socket.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Address {
    /// IPv4 or IPv6.
    Ip(std::net::SocketAddr),
    /// A Unix socket.
    Unix(UnixAddress),
    /// Another address family (`AF_*`), whose addresses this crate does not read. 0 is no address: a message from a Unix socket without
    /// a name, or bytes of a connection.
    Other(u16),
}

impl Address {
    /// The address that the kernel wrote as `bytes`, a `sockaddr` as long as it said. Of none at all it is `Other(0)`.
    pub fn from_bytes(bytes: &[u8]) -> Self {
        let mut raw = RawAddress::room();
        let len = bytes.len().min(size_of::<libc::sockaddr_storage>());
        // SAFETY: both are that long, and any bytes are a value of the storage, which is made of integers only.
        unsafe { (&raw mut raw.storage).cast::<u8>().copy_from_nonoverlapping(bytes.as_ptr(), len) };
        raw.len = len as libc::socklen_t;
        raw.read()
    }

    /// The `sockaddr` of the address, for a system call such as `bind(2)`: the way back from [`from_bytes`](Self::from_bytes). Of `Other` it is the
    /// error [`AddressFamily`](RingError::AddressFamily).
    pub fn to_bytes(&self) -> io::Result<Vec<u8>> {
        let raw = RawAddress::new(self)?;
        // SAFETY: the storage is initialized, all of it, and no address is longer.
        Ok(unsafe { std::slice::from_raw_parts((&raw const raw.storage).cast::<u8>(), raw.len as usize) }.to_vec())
    }
}

impl From<std::net::SocketAddr> for Address {
    fn from(address: std::net::SocketAddr) -> Self {
        Self::Ip(address)
    }
}

impl From<UnixAddress> for Address {
    fn from(address: UnixAddress) -> Self {
        Self::Unix(address)
    }
}

/// An address as the kernel reads and writes it, with its length. On the heap, where the kernel finds it.
struct RawAddress {
    storage: libc::sockaddr_storage,
    len: libc::socklen_t,
}

/// Where the kernel expects the path in a `sockaddr_un`.
const UNIX_PATH_OFFSET: usize = mem::offset_of!(libc::sockaddr_un, sun_path);

impl RawAddress {
    /// Room for any address.
    fn room() -> Self {
        // SAFETY: `sockaddr_storage` is made of integers only, for which zero is a value.
        let storage = unsafe { mem::zeroed() };
        Self { storage, len: size_of::<libc::sockaddr_storage>() as libc::socklen_t }
    }

    fn empty() -> Box<Self> {
        Box::new(Self::room())
    }

    /// The storage as the address type of one family.
    ///
    /// # Safety
    /// `T` must be a C `sockaddr_*` type.
    unsafe fn view<T>(&mut self) -> &mut T {
        const { assert!(size_of::<T>() <= size_of::<libc::sockaddr_storage>() && align_of::<T>() <= align_of::<libc::sockaddr_storage>()) };
        // SAFETY: the storage is large enough and aligned (checked), initialized, and any bytes are a valid `T`: it is made
        // of integers only (the caller's promise).
        unsafe { &mut *(&raw mut self.storage).cast::<T>() }
    }

    fn new(address: &Address) -> io::Result<Box<Self>> {
        let mut raw = Self::empty();
        raw.len = match address {
            Address::Ip(std::net::SocketAddr::V4(address)) => {
                // SAFETY: a C address type.
                let to = unsafe { raw.view::<libc::sockaddr_in>() };
                to.sin_family = libc::AF_INET as libc::sa_family_t;
                to.sin_port = address.port().to_be();
                to.sin_addr.s_addr = u32::from_ne_bytes(address.ip().octets());
                size_of::<libc::sockaddr_in>()
            }
            Address::Ip(std::net::SocketAddr::V6(address)) => {
                // SAFETY: a C address type.
                let to = unsafe { raw.view::<libc::sockaddr_in6>() };
                to.sin6_family = libc::AF_INET6 as libc::sa_family_t;
                to.sin6_port = address.port().to_be();
                to.sin6_flowinfo = address.flowinfo();
                to.sin6_addr.s6_addr = address.ip().octets();
                to.sin6_scope_id = address.scope_id();
                size_of::<libc::sockaddr_in6>()
            }
            Address::Unix(address) => {
                // SAFETY: a C address type.
                let to = unsafe { raw.view::<libc::sockaddr_un>() };
                to.sun_family = libc::AF_UNIX as libc::sa_family_t;
                // A path starts at once and ends with a NUL; an abstract name follows a NUL and has no end mark. The
                // standard library checked that either fits.
                let (start, name, end) = match (address.as_pathname(), address.as_abstract_name()) {
                    (Some(path), _) => (0, path.as_os_str().as_bytes(), 1),
                    (None, Some(name)) => (1, name, 0),
                    (None, None) => (0, &[][..], 0),
                };
                for (to, from) in to.sun_path[start..].iter_mut().zip(name) {
                    *to = *from as libc::c_char;
                }
                UNIX_PATH_OFFSET + start + name.len() + end
            }
            Address::Other(_) => return Err(RingError::AddressFamily.into()),
        } as libc::socklen_t;
        Ok(raw)
    }

    /// The address the kernel wrote.
    fn read(&mut self) -> Address {
        match self.storage.ss_family.into() {
            libc::AF_INET => {
                // SAFETY: a C address type.
                let from = unsafe { self.view::<libc::sockaddr_in>() };
                let ip = Ipv4Addr::from(from.sin_addr.s_addr.to_ne_bytes());
                Address::Ip(SocketAddrV4::new(ip, u16::from_be(from.sin_port)).into())
            }
            libc::AF_INET6 => {
                // SAFETY: a C address type.
                let from = unsafe { self.view::<libc::sockaddr_in6>() };
                let ip = Ipv6Addr::from(from.sin6_addr.s6_addr);
                let port = u16::from_be(from.sin6_port);
                Address::Ip(SocketAddrV6::new(ip, port, from.sin6_flowinfo, from.sin6_scope_id).into())
            }
            libc::AF_UNIX => {
                let len = (self.len as usize).saturating_sub(UNIX_PATH_OFFSET);
                // SAFETY: a C address type.
                let from = unsafe { self.view::<libc::sockaddr_un>() };
                let name = from.sun_path.map(|byte| byte as u8);
                let name = &name[..len.min(name.len())];
                let address = match name.split_first() {
                    Some((0, name)) => UnixAddress::from_abstract_name(name),
                    // Up to the NUL. A client without a name, the usual case, has an empty one. A path that fills all of it has no NUL,
                    // and loses its last byte, as in the standard library, which has no address for it either.
                    _ => {
                        let name = &name[..name.len().min(from.sun_path.len() - 1)];
                        // UNWRAP: does not panic. `split` always has a first part; without one the name would be empty.
                        UnixAddress::from_pathname(OsStr::from_bytes(name.split(|&byte| byte == 0).next().unwrap_or_default()))
                    }
                };
                address.map_or(Address::Other(libc::AF_UNIX as u16), Address::Unix)
            }
            _ => Address::Other(self.storage.ss_family),
        }
    }
}

/// The operation of [`send_to`].
pub struct SendTo<F, B, By = ()> {
    socket: F,
    buf: B,
    address: Box<RawAddress>,
    flags: i32,
    /// Whose implementation of the buffer trait is used.
    by: PhantomData<fn() -> By>,
}

/// Send the initialized bytes of `buf` to `address`, as one message, like `sendto(2)`. `flags` as for [`send`].
pub fn send_to<F, B, By>(ring: &Handle, socket: &F, buf: B, address: impl Into<Address>, flags: i32) -> Op<SendTo<F, B, By>>
where
    F: AsTarget + Clone,
    B: IoBuf<By>,
    By: 'static,
{
    let flags = with_safety(flags, libc::MSG_NOSIGNAL, ring.settings().send_no_signal);
    let send = |address| SendTo { socket: socket.clone(), buf, address, flags, by: PhantomData };
    match RawAddress::new(&address.into()) {
        Ok(address) => ring.start(send(address)),
        Err(error) => ring.reject(send(RawAddress::empty()), error),
    }
}

// SAFETY: as for `Send`; the address is on the heap.
unsafe impl<F: AsTarget, B: IoBuf<By>, By: 'static> Operation for SendTo<F, B, By> {
    type Output = BufResult<usize, B>;

    fn entry(&mut self) -> Entry {
        let (ptr, len) = (self.buf.read_ptr(), entry_len(self.buf.bytes_init()));
        let (address, address_len) = ((&raw const self.address.storage).cast(), self.address.len);
        with_target!(self.socket.target(), |fd| {
            opcode::Send::new(fd, ptr, len).flags(self.flags).dest_addr(address).dest_addr_len(address_len).build()
        })
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        (result.map(|n| n as usize), self.buf)
    }
}

/// What `recvmsg(2)` takes for one buffer, and all that points to. On the heap, where the kernel finds it.
struct Envelope {
    header: libc::msghdr,
    piece: libc::iovec,
    address: RawAddress,
}

/// A header that names nothing.
fn no_header() -> libc::msghdr {
    // SAFETY: integers and pointers only, for which zero is a value.
    unsafe { mem::zeroed() }
}

/// The operation of [`recv_from`].
pub struct RecvFrom<F, B, By = ()> {
    socket: F,
    buf: B,
    envelope: Box<Envelope>,
    flags: i32,
    /// Whose implementation of the buffer trait is used.
    by: PhantomData<fn() -> By>,
}

/// Receive one message into `buf`, and the address it came from, like `recvfrom(2)`. Otherwise as [`recv`]: what does not fit is lost.
pub fn recv_from<F, B, By>(ring: &Handle, socket: &F, mut buf: B, flags: i32) -> Op<RecvFrom<F, B, By>>
where
    F: AsTarget + Clone,
    B: IoBufMut<By>,
    By: 'static,
{
    prepare(&mut buf, flags);
    let piece = libc::iovec { iov_base: std::ptr::null_mut(), iov_len: 0 };
    let envelope = Box::new(Envelope { header: no_header(), piece, address: RawAddress::room() });
    ring.start(RecvFrom { socket: socket.clone(), buf, envelope, flags, by: PhantomData })
}

impl<F, B: IoBufMut<By>, By: 'static> RecvFrom<F, B, By> {
    /// The header, filled in.
    fn header(&mut self) -> *mut libc::msghdr {
        self.envelope.piece = libc::iovec { iov_base: self.buf.write_ptr().cast(), iov_len: self.buf.bytes_total() };
        let envelope = &raw mut *self.envelope;
        // SAFETY: it is alive. All pointers come from the one to the whole, so that none ends the use of another.
        unsafe {
            (*envelope).header.msg_name = (&raw mut (*envelope).address.storage).cast();
            (*envelope).header.msg_namelen = (*envelope).address.len;
            (*envelope).header.msg_iov = &raw mut (*envelope).piece;
            (*envelope).header.msg_iovlen = 1;
            &raw mut (*envelope).header
        }
    }

    fn finish(mut self, result: io::Result<u32>) -> BufResult<(usize, Address), B> {
        let result = result.map(|n| {
            // SAFETY: the kernel says so, and `recv_from` prepared the buffer.
            unsafe { received(&mut self.buf, n as usize) };
            self.envelope.address.len = self.envelope.header.msg_namelen;
            (n as usize, self.envelope.address.read())
        });
        (result, self.buf)
    }
}

// SAFETY: as for `Recv`; the header and all it points to are on the heap.
unsafe impl<F: AsTarget, B: IoBufMut<By>, By: 'static> Operation for RecvFrom<F, B, By> {
    type Output = BufResult<(usize, Address), B>;

    fn entry(&mut self) -> Entry {
        let header = self.header();
        with_target!(self.socket.target(), |fd| opcode::RecvMsg::new(fd, header).flags(self.flags as u32).build())
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        self.finish(result)
    }
}

/// How many buffers the kernel takes at once. More are left out, as in the standard library: a short transfer.
const MOST_PIECES: usize = libc::UIO_MAXIOV as usize;

/// The operation of [`recv_vectored`].
pub struct RecvVectored<F, B, By = ()> {
    socket: F,
    bufs: Vec<B>,
    pieces: Vec<libc::iovec>,
    header: Box<libc::msghdr>,
    flags: i32,
    /// Whose implementation of the buffer trait is used.
    by: PhantomData<fn() -> By>,
}

/// As [`recv`], into several buffers, one after the other: the next is used once one is full. Those that nothing came for are empty then.
/// Only the first 1024 are used.
pub fn recv_vectored<F, B, By>(ring: &Handle, socket: &F, mut bufs: Vec<B>, flags: i32) -> Op<RecvVectored<F, B, By>>
where
    F: AsTarget + Clone,
    B: IoBufMut<By>,
    By: 'static,
{
    bufs.iter_mut().for_each(|buf| prepare(buf, flags));
    let header = Box::new(no_header());
    ring.start(RecvVectored { socket: socket.clone(), bufs, pieces: Vec::new(), header, flags, by: PhantomData })
}

impl<F, B: IoBufMut<By>, By: 'static> RecvVectored<F, B, By> {
    /// The header, filled in.
    fn header(&mut self) -> *mut libc::msghdr {
        let piece = |buf: &mut B| libc::iovec { iov_base: buf.write_ptr().cast(), iov_len: buf.bytes_total() };
        self.pieces = self.bufs.iter_mut().take(MOST_PIECES).map(piece).collect();
        (self.header.msg_iov, self.header.msg_iovlen) = (self.pieces.as_mut_ptr(), self.pieces.len());
        &raw mut *self.header
    }

    fn finish(mut self, result: io::Result<u32>) -> BufResult<usize, Vec<B>> {
        let result = result.map(|n| n as usize);
        if let Ok(n) = result {
            // SAFETY: the kernel says so, and `recv_vectored` prepared the buffers.
            self.bufs.iter_mut().fold(n, |left, buf| unsafe { received(buf, left) });
        }
        (result, self.bufs)
    }
}

// SAFETY: as for `Recv`; the header and the pieces are on the heap.
unsafe impl<F: AsTarget, B: IoBufMut<By>, By: 'static> Operation for RecvVectored<F, B, By> {
    type Output = BufResult<usize, Vec<B>>;

    fn entry(&mut self) -> Entry {
        let header = self.header();
        with_target!(self.socket.target(), |fd| opcode::RecvMsg::new(fd, header).flags(self.flags as u32).build())
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        self.finish(result)
    }
}

/// The operation of [`send_vectored`].
pub struct SendVectored<F, B, By = ()> {
    socket: F,
    bufs: Vec<B>,
    pieces: Vec<libc::iovec>,
    header: Box<libc::msghdr>,
    flags: i32,
    /// Whose implementation of the buffer trait is used.
    by: PhantomData<fn() -> By>,
}

/// As [`send`], from several buffers, one after the other. On a socket for messages they are one message. Only the first 1024 are used.
pub fn send_vectored<F, B, By>(ring: &Handle, socket: &F, bufs: Vec<B>, flags: i32) -> Op<SendVectored<F, B, By>>
where
    F: AsTarget + Clone,
    B: IoBuf<By>,
    By: 'static,
{
    let flags = with_safety(flags, libc::MSG_NOSIGNAL, ring.settings().send_no_signal);
    let header = Box::new(no_header());
    ring.start(SendVectored { socket: socket.clone(), bufs, pieces: Vec::new(), header, flags, by: PhantomData })
}

impl<F, B: IoBuf<By>, By: 'static> SendVectored<F, B, By> {
    /// The header, filled in.
    fn header(&mut self) -> *const libc::msghdr {
        let piece = |buf: &B| libc::iovec { iov_base: buf.read_ptr().cast_mut().cast(), iov_len: buf.bytes_init() };
        self.pieces = self.bufs.iter().take(MOST_PIECES).map(piece).collect();
        (self.header.msg_iov, self.header.msg_iovlen) = (self.pieces.as_mut_ptr(), self.pieces.len());
        &raw const *self.header
    }
}

// SAFETY: as for `Send`; the header and the pieces are on the heap.
unsafe impl<F: AsTarget, B: IoBuf<By>, By: 'static> Operation for SendVectored<F, B, By> {
    type Output = BufResult<usize, Vec<B>>;

    fn entry(&mut self) -> Entry {
        let header = self.header();
        with_target!(self.socket.target(), |fd| opcode::SendMsg::new(fd, header).flags(self.flags as u32).build())
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        (result.map(|n| n as usize), self.bufs)
    }
}

/// The operation of [`accept`].
pub struct Accept<F> {
    socket: F,
    peer: Box<RawAddress>,
    flags: i32,
}

/// Accept a connection on a listening socket, like `accept4(2)`. `flags` are `SOCK_*` flags for the new socket;
/// `SOCK_CLOEXEC` is added, so it is closed on `exec`, unless the setting
/// [`accept_close_on_exec`](gk_ring_contracts::builder::GkRingBuilder#structfield.accept_close_on_exec) is off.
///
/// If the future is dropped, a connection that came all the same is closed.
pub fn accept<F: AsTarget + Clone>(ring: &Handle, socket: &F, flags: i32) -> Op<Accept<F>> {
    let flags = with_safety(flags, libc::SOCK_CLOEXEC, ring.settings().accept_close_on_exec);
    ring.start(Accept { socket: socket.clone(), peer: RawAddress::empty(), flags })
}

// SAFETY: the address is on the heap; the value holds the socket.
unsafe impl<F: AsTarget> Operation for Accept<F> {
    type Output = io::Result<(SharedFd, Address)>;

    fn entry(&mut self) -> Entry {
        let (address, len) = ((&raw mut self.peer.storage).cast(), &raw mut self.peer.len);
        with_target!(self.socket.target(), |fd| opcode::Accept::new(fd, address, len).flags(self.flags).build())
    }

    fn complete(mut self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        // SAFETY: the result of an accept is a new descriptor.
        let socket = result.map(|fd| unsafe { opened(fd) })?;
        Ok((socket, self.peer.read()))
    }

    fn discard(self, result: io::Result<u32>, flags: u32) {
        drop(self.complete(result, flags));
    }

    /// The kernel may still write the address: it is leaked. A connection that it accepts all the same stays open, as nobody hears its number.
    fn lost(self) -> Result<Self::Output, Self> {
        Box::leak(self.peer);
        Ok(Err(RingError::Closed.into()))
    }
}

/// The operation of [`connect`].
pub struct Connect<F> {
    socket: F,
    address: Box<RawAddress>,
}

/// Connect the socket, like `connect(2)`.
///
/// After an error, or if the future is dropped, start again with a new socket.
pub fn connect<F: AsTarget + Clone>(ring: &Handle, socket: &F, address: impl Into<Address>) -> Op<Connect<F>> {
    match RawAddress::new(&address.into()) {
        Ok(address) => ring.start(Connect { socket: socket.clone(), address }),
        Err(error) => ring.reject(Connect { socket: socket.clone(), address: RawAddress::empty() }, error),
    }
}

// SAFETY: the address is on the heap; the value holds the socket.
unsafe impl<F: AsTarget> Operation for Connect<F> {
    type Output = io::Result<()>;

    fn entry(&mut self) -> Entry {
        let (address, len) = ((&raw const self.address.storage).cast(), self.address.len);
        with_target!(self.socket.target(), |fd| opcode::Connect::new(fd, address, len).build())
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<()> {
        result.map(drop)
    }

    /// The kernel may still read the address: it is leaked. Whether the socket was connected is not known.
    fn lost(self) -> Result<Self::Output, Self> {
        Box::leak(self.address);
        Ok(Err(RingError::Closed.into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_comes_back_from_its_bytes() -> io::Result<()> {
        let v6 = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 7, 8, 9);
        let addresses: [(Address, usize); 6] = [
            (std::net::SocketAddr::from(([127, 0, 0, 1], 80)).into(), 16),
            (std::net::SocketAddr::from(v6).into(), 28),
            (UnixAddress::from_pathname("/tmp/a")?.into(), 2 + 7),
            (UnixAddress::from_pathname("x".repeat(107))?.into(), 110),
            (UnixAddress::from_abstract_name("name")?.into(), 2 + 5),
            (UnixAddress::from_pathname("")?.into(), 2),
        ];
        for (address, len) in addresses {
            let bytes = address.to_bytes()?;
            assert_eq!(bytes.len(), len, "{address:?}");
            assert_eq!(format!("{:?}", Address::from_bytes(&bytes)), format!("{address:?}"));
        }
        assert_eq!(Address::Other(40).to_bytes().map_err(|error| error.raw_os_error()), Err(Some(libc::EAFNOSUPPORT)));
        Ok(())
    }

    /// What `send` asks of the kernel. The effect cannot be seen: io_uring raised no signal in any case (docs/QA.md Q22).
    #[test]
    fn a_safety_flag_is_added_only_if_wanted_and_never_taken_away() {
        let (more, safe) = (libc::MSG_MORE, libc::MSG_NOSIGNAL);
        assert_eq!((with_safety(more, safe, true), with_safety(more, safe, false)), (more | safe, more));
        assert_eq!(with_safety(more | safe, safe, false), more | safe);
    }

    #[test]
    fn bytes_that_are_no_address_are_told_as_such() {
        assert!(matches!(Address::from_bytes(&[]), Address::Other(0)));
        assert!(matches!(Address::from_bytes(&[0xff; 500]), Address::Other(0xffff)));
        // The kernel never cuts one so short.
        assert!(matches!(Address::from_bytes(&(libc::AF_INET as u16).to_ne_bytes()), Address::Ip(address) if address.port() == 0));
    }

    #[test]
    fn addresses_survive_the_way_to_the_kernel_and_back() -> Result<(), Box<dyn std::error::Error>> {
        let unix = |path| UnixAddress::from_pathname(path).map(Address::Unix);
        let long = "x".repeat(107);
        let addresses = [
            (Address::Ip("1.2.3.4:5678".parse()?), 16),
            (Address::Ip(SocketAddrV6::new("fe80::1".parse()?, 80, 7, 3).into()), 28),
            (unix("/a")?, 2 + 3),
            (unix("")?, 2),
            (unix(&long)?, 2 + 108),
            (Address::Unix(UnixAddress::from_abstract_name(b"a\0b")?), 2 + 4),
            (Address::Unix(UnixAddress::from_abstract_name(&long)?), 2 + 108),
        ];
        for (address, len) in addresses {
            let mut raw = RawAddress::new(&address)?;
            // SAFETY: that much of the storage is written.
            let bytes = unsafe { std::slice::from_raw_parts((&raw const raw.storage).cast::<u8>(), len as usize) };
            // Anywhere in a buffer.
            let moved = [&[0], bytes].concat();
            assert_eq!(format!("{:?}", Address::from_bytes(&moved[1..])), format!("{address:?}"));
            assert_eq!(raw.len, len, "{address:?}");
            assert_eq!(format!("{:?}", raw.read()), format!("{address:?}"));
        }
        assert!(RawAddress::new(&Address::Other(40)).is_err());
        Ok(())
    }

    #[test]
    fn a_unix_path_without_an_end_mark_loses_its_last_byte() -> io::Result<()> {
        let mut raw = RawAddress::new(&Address::Unix(UnixAddress::from_pathname("/a")?))?;
        // SAFETY: a C address type.
        unsafe { raw.view::<libc::sockaddr_un>() }.sun_path = [b'x' as libc::c_char; 108];
        raw.len = 2 + 109;
        let Address::Unix(address) = raw.read() else { panic!("not Unix") };
        assert_eq!(address.as_pathname(), Some(std::path::Path::new(&"x".repeat(107))));
        assert!(matches!(RawAddress::empty().read(), Address::Other(0)), "the kernel wrote none");
        Ok(())
    }

    /// What the kernel does with a message that comes: `bytes` go to the pieces, and `from` to where the address is wanted.
    ///
    /// # Safety
    /// `header` is one that an operation made, which was not moved since.
    unsafe fn arrive(header: *mut libc::msghdr, mut bytes: &[u8], from: &mut RawAddress) -> io::Result<u32> {
        let count = bytes.len() as u32;
        // SAFETY: the caller's promise: the pointers lead to memory of that size.
        unsafe {
            for index in 0..(*header).msg_iovlen {
                let piece = (*header).msg_iov.add(index).read();
                let (here, rest) = bytes.split_at(piece.iov_len.min(bytes.len()));
                piece.iov_base.cast::<u8>().copy_from_nonoverlapping(here.as_ptr(), here.len());
                bytes = rest;
            }
            if !(*header).msg_name.is_null() {
                assert_eq!((*header).msg_namelen as usize, size_of::<libc::sockaddr_storage>());
                (*header).msg_name.cast::<u8>().copy_from_nonoverlapping((&raw const from.storage).cast(), from.len as usize);
                (*header).msg_namelen = from.len;
            }
        }
        Ok(count - bytes.len() as u32)
    }

    #[test]
    fn a_message_lands_in_the_buffers_and_its_address_beside_it() -> io::Result<()> {
        let address = Address::Unix(UnixAddress::from_abstract_name("from")?);
        let mut from = RawAddress::new(&address)?;
        let piece = libc::iovec { iov_base: std::ptr::null_mut(), iov_len: 0 };
        let envelope = Box::new(Envelope { header: no_header(), piece, address: RawAddress::room() });
        let mut one = RecvFrom { socket: (), buf: Vec::<u8>::with_capacity(8), envelope, flags: 0, by: PhantomData::<fn() -> ()> };
        // SAFETY: made here, and not moved.
        let result = unsafe { arrive(one.header(), b"hello", &mut from) };
        let (result, buf) = one.finish(result);
        let (n, came_from) = result?;
        assert_eq!((n, &buf[..], format!("{came_from:?}")), (5, &b"hello"[..], format!("{address:?}")));

        let bufs = vec![Vec::with_capacity(2), Vec::new(), Vec::with_capacity(9), b"old".to_vec()];
        let rooms: usize = bufs[..2].iter().map(Vec::capacity).sum();
        let header = Box::new(no_header());
        let mut several = RecvVectored { socket: (), bufs, pieces: Vec::new(), header, flags: 0, by: PhantomData::<fn() -> ()> };
        // SAFETY: made here, and not moved.
        let result = unsafe { arrive(several.header(), b"abcdef", &mut from) };
        let (n, bufs) = several.finish(result);
        assert_eq!((n?, bufs), (6, vec![b"abcdef"[..rooms].to_vec(), vec![], b"abcdef"[rooms..].to_vec(), vec![]]));

        let header = Box::new(no_header());
        let bufs = vec!["ab", "", "cd"];
        let mut send = SendVectored { socket: (), bufs, pieces: Vec::new(), header, flags: 0, by: PhantomData::<fn() -> ()> };
        let header = send.header();
        // SAFETY: made here, and not moved.
        let sent = unsafe { std::slice::from_raw_parts((*header).msg_iov, (*header).msg_iovlen) }.iter().flat_map(|piece| {
            // SAFETY: it names a buffer.
            unsafe { std::slice::from_raw_parts(piece.iov_base.cast::<u8>(), piece.iov_len) }.to_vec()
        });
        assert_eq!(sent.collect::<Vec<_>>(), b"abcd");
        Ok(())
    }
}
