//! Operations on sockets. Each function starts one and returns its future.
//!
//! They are ordinary [`Operation`]s: this module uses nothing of the ring that another crate could not. A socket is made
//! with the standard library (`TcpListener::bind`) or with `socket(2)`, and handed to [`SharedFd::new`].
//!
//! On a socket in non-blocking mode an operation that would have to wait fails with `EAGAIN` instead. Several sends, or
//! several receives, at once on one stream have no order among them.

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

use io_uring::{opcode, squeue::Entry};

use crate::{
    BufResult,
    buf::{IoBuf, IoBufMut},
    entry_len,
    ring::{AsTarget, Handle, Op, Operation, SharedFd, opened},
    with_target,
};

/// `flags` with the safety flag `safety`, if the settings of the ring want it. If not, the caller's own flags stand.
fn with_safety(flags: i32, safety: i32, wanted: bool) -> i32 {
    if wanted { flags | safety } else { flags }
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
    if flags & libc::MSG_TRUNC != 0 {
        // The kernel may count bytes that it did not write (it drops them on a TCP stream), and `set_init` must not make
        // memory readable that nobody wrote.
        // SAFETY: `IoBufMut` promises that much writable memory.
        unsafe { buf.write_ptr().write_bytes(0, buf.bytes_total()) };
    }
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
            let n = n.min(self.buf.bytes_total());
            // SAFETY: the kernel wrote `n` bytes, or `recv` did before.
            unsafe { self.buf.set_init(n) };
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
/// [`send_no_signal`](crate::ring::GkRingBuilder#structfield.send_no_signal) is off.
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
    /// Another address family (`AF_*`), whose addresses this crate does not read. Also a Unix path too long for the standard
    /// library.
    Other(u16),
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
    fn empty() -> Box<Self> {
        // SAFETY: `sockaddr_storage` is made of integers only, for which zero is a value.
        let storage = unsafe { mem::zeroed() };
        Box::new(Self { storage, len: size_of::<libc::sockaddr_storage>() as libc::socklen_t })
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
            Address::Other(_) => return Err(io::Error::from_raw_os_error(libc::EAFNOSUPPORT)),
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
                    // Up to the NUL. A client without a name, the usual case, has an empty one.
                    // UNWRAP: does not panic. `split` always has a first part; without one the name would be empty.
                    _ => UnixAddress::from_pathname(OsStr::from_bytes(name.split(|&byte| byte == 0).next().unwrap_or_default())),
                };
                address.map_or(Address::Other(libc::AF_UNIX as u16), Address::Unix)
            }
            _ => Address::Other(self.storage.ss_family),
        }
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
/// [`accept_close_on_exec`](crate::ring::GkRingBuilder#structfield.accept_close_on_exec) is off.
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
}

/// The operation of [`connect`].
pub struct Connect<F> {
    socket: F,
    address: Box<RawAddress>,
}

/// Connect the socket, like `connect(2)`. It waits for the connection also on a socket in non-blocking mode.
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
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What `send` asks of the kernel. The effect cannot be seen: io_uring raised no signal in any case (docs/QA.md Q22).
    #[test]
    fn a_safety_flag_is_added_only_if_wanted_and_never_taken_away() {
        let (more, safe) = (libc::MSG_MORE, libc::MSG_NOSIGNAL);
        assert_eq!((with_safety(more, safe, true), with_safety(more, safe, false)), (more | safe, more));
        assert_eq!(with_safety(more | safe, safe, false), more | safe);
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
            assert_eq!(raw.len, len, "{address:?}");
            assert_eq!(format!("{:?}", raw.read()), format!("{address:?}"));
        }
        assert!(RawAddress::new(&Address::Other(40)).is_err());
        Ok(())
    }

    #[test]
    fn a_unix_path_without_an_end_mark_is_not_an_error() -> io::Result<()> {
        let mut raw = RawAddress::new(&Address::Unix(UnixAddress::from_pathname("/a")?))?;
        // SAFETY: a C address type.
        unsafe { raw.view::<libc::sockaddr_un>() }.sun_path = [b'x' as libc::c_char; 108];
        raw.len = 2 + 109;
        assert!(matches!(raw.read(), Address::Other(1)));
        Ok(())
    }
}
