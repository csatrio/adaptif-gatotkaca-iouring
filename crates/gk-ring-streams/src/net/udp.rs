//! UDP.
//!
//! With the setting `udp_recv_from_multishot` the messages come from one multishot entry, into buffers that the UDP sockets of a ring share
//! ([`shared_buffers`]). All receives and peeks then look at what it brought: one that asked the kernel would pass over what waits here.

use std::{
    cell::{OnceCell, RefCell},
    collections::VecDeque,
    io, mem,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs},
    rc::{Rc, Weak},
};

use bytes::BytesMut;

use gk_ring_contracts::{
    buf::{BufResult, IoBuf, IoBufMut},
    builder::GkRingBuilder,
    completion::Completion,
    errors::RingError,
    socket::SocketOptions,
    target::Target,
};
use gk_ring_core::{net::Address, ring::Handle};
use io_uring::squeue::Entry;

use super::{
    MessageSocket, Socket, as_std, fed,
    feed::{Came, Fed, Next, Source},
    ip, limited, make, socket,
};
use crate::{
    MESSAGE_HEAD,
    pool::{Group, Head},
};

/// A UDP socket: [`std::net::UdpSocket`] on a ring.
///
/// A message that is longer than the room of the buffer is cut, and the rest is lost.
///
/// With the setting [`udp_recv_from_multishot`](gk_ring_contracts::builder::GkRingBuilder#structfield.udp_recv_from_multishot) one entry of the
/// ring receives all messages: see the [module](super#one-entry-for-all-messages).
pub struct UdpSocket(Socket<Fed<std::net::UdpSocket, Datagrams>>);

socket!(UdpSocket, std::net::UdpSocket, SocketAddr);
fed!(UdpSocket, std::net::UdpSocket, "udp_recv_from_multishot", "messages", "recv_from");
limited!(UdpSocket, std::net::UdpSocket, SocketAddr);

impl UdpSocket {
    /// Bind to the first of the addresses that can be bound, as in the standard library. The `options` are set before.
    pub fn bind(ring: &Handle, address: impl ToSocketAddrs, options: &SocketOptions) -> io::Result<Self> {
        Socket::made(ring, Fed::new(ring, make::udp_socket(address, options)?.into()), options).map(Self)
    }

    /// The method [`connect`](std::net::UdpSocket::connect) of the standard library: note the peer for [`send`](Self::send) and
    /// [`recv`](Self::recv). It does not wait.
    pub fn connect(&self, address: impl ToSocketAddrs) -> io::Result<()> {
        self.0.0.std.connect(address)
    }

    /// Receive a message, and the address it came from.
    pub async fn recv_from<B: IoBufMut<By>, By: 'static>(&self, buf: B) -> BufResult<(usize, SocketAddr), B> {
        with_address(self.0.receive(buf, 0).await)
    }

    /// As [`recv_from`](Self::recv_from), but the message stays for the next receive.
    pub async fn peek_from<B: IoBufMut<By>, By: 'static>(&self, buf: B) -> BufResult<(usize, SocketAddr), B> {
        with_address(self.0.receive(buf, libc::MSG_PEEK).await)
    }

    /// Receive a message from the peer of [`connect`](Self::connect), or from anybody without one.
    pub async fn recv<B: IoBufMut<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
        self.0.receive_alone(buf, 0).await
    }

    /// As [`recv`](Self::recv), but the message stays for the next receive.
    pub async fn peek<B: IoBufMut<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
        self.0.receive_alone(buf, libc::MSG_PEEK).await
    }

    /// Send the bytes of `buf` as one message to the first of the addresses, as in the standard library. Without one it is
    /// `InvalidInput`.
    pub async fn send_to<B: IoBuf<By>, By: 'static>(&self, buf: B, address: impl ToSocketAddrs) -> BufResult<usize, B> {
        match address.to_socket_addrs().map(|mut addresses| addresses.next()) {
            Ok(Some(address)) => self.0.send_to(buf, &address.into()).await,
            // The error of the standard library, which has a text of its own. Nothing is sent.
            Ok(None) => (self.0.0.std.send_to(&[], &[][..] as &[SocketAddr]), buf),
            Err(error) => (Err(error), buf),
        }
    }

    /// Send the bytes of `buf` as one message to the peer of [`connect`](Self::connect).
    pub async fn send<B: IoBuf<By>, By: 'static>(&self, buf: B) -> BufResult<usize, B> {
        self.0.send_one(buf).await
    }

    as_std! { std::net::UdpSocket:
        set_broadcast(broadcast: bool) -> ();
        broadcast() -> bool;
        set_multicast_loop_v4(on: bool) -> ();
        multicast_loop_v4() -> bool;
        set_multicast_ttl_v4(ttl: u32) -> ();
        multicast_ttl_v4() -> u32;
        set_multicast_loop_v6(on: bool) -> ();
        multicast_loop_v6() -> bool;
        join_multicast_v4(group: &Ipv4Addr, interface: &Ipv4Addr) -> ();
        join_multicast_v6(group: &Ipv6Addr, interface: u32) -> ();
        leave_multicast_v4(group: &Ipv4Addr, interface: &Ipv4Addr) -> ();
        leave_multicast_v6(group: &Ipv6Addr, interface: u32) -> ();
        set_ttl(ttl: u32) -> ();
        ttl() -> u32;
    }
}

impl MessageSocket for UdpSocket {
    type Address = SocketAddr;

    fn address(from: Address) -> io::Result<SocketAddr> {
        ip(from)
    }
}

fn with_address<B>((result, buf): BufResult<(usize, Address), B>) -> BufResult<(usize, SocketAddr), B> {
    (result.and_then(|(n, address)| Ok((n, ip(address)?))), buf)
}

/// The longest message that UDP has room to tell of. A buffer that has less would cut one that the caller has room for.
const LONGEST: u32 = 0xffff;

/// The messages of one socket.
pub(super) struct Datagrams {
    head: Head,
    buffers: OnceCell<Rc<Group>>,
}

impl Default for Datagrams {
    fn default() -> Self {
        Self { head: Head::new(), buffers: OnceCell::new() }
    }
}

pub(super) struct Datagram {
    bytes: BytesMut,
    from: Address,
    // OPTION: `None` for a copy, whose memory is of no group.
    group: Option<Rc<Group>>,
}

impl Datagram {
    fn copy(&self) -> Self {
        Self { bytes: BytesMut::from(&self.bytes[..]), from: self.from.clone(), group: None }
    }
}

impl Drop for Datagram {
    fn drop(&mut self) {
        if let Some(group) = &self.group {
            group.give(mem::take(&mut self.bytes));
        }
    }
}

// SAFETY: the entry points to the head, which is part of this.
unsafe impl Source for Datagrams {
    type Item = Datagram;

    // The kernel tells it only once, and the next receive has to have it.
    const KEEPS_ERRORS: bool = true;

    fn ahead(settings: &GkRingBuilder) -> u32 {
        settings.udp_recv_from_ahead
    }

    fn entry(&self, ring: &Handle, file: Target) -> io::Result<Entry> {
        let group = match self.buffers.get() {
            Some(group) => group,
            None => {
                let group = shared_buffers(ring)?;
                self.buffers.get_or_init(|| group)
            }
        };
        if !group.any_free() {
            // The kernel would only end it again. Always so with `SqPoll`. The caller hears nothing of this: an ordinary receive follows.
            return Err(RingError::TooManyInFlight.into());
        }
        Ok(self.head.entry(file, group.id()))
    }

    fn came(&self, completion: &Completion) -> Came<Datagram> {
        // There since the entry was made.
        let Some(group) = self.buffers.get() else { return Came::Nothing };
        if let Some(bytes) = group.filled(completion) {
            let mut message = Datagram { bytes, from: Address::Other(0), group: Some(group.clone()) };
            return match self.head.open(&mut message.bytes) {
                Ok(from) => {
                    message.from = from;
                    Came::One(message)
                }
                Err(error) => Came::Failed(error.into()),
            };
        }
        match completion.result() {
            Err(error) if error.raw_os_error() == Some(libc::ENOBUFS) => {
                group.ran_dry();
                Came::Nothing
            }
            // Stopped by us or by the end of the ring, which the next start tells, or by a signal.
            Err(error) if [Some(libc::ECANCELED), Some(libc::EINTR)].contains(&error.raw_os_error()) => Came::Nothing,
            Err(error) => Came::Failed(error),
            Ok(_) => Came::Nothing,
        }
    }
}

/// The buffers for the messages of all UDP sockets of `ring`: made for the first that receives, gone with the last.
fn shared_buffers(ring: &Handle) -> io::Result<Rc<Group>> {
    thread_local! {
        /// Those of each ring of this thread.
        static GROUPS: RefCell<Vec<Weak<Group>>> = const { RefCell::new(Vec::new()) };
    }
    let known = GROUPS.try_with(|groups| {
        let mut groups = groups.borrow_mut();
        groups.retain(|group| group.strong_count() > 0);
        groups.iter().filter_map(Weak::upgrade).find(|group| group.ring().is_same(ring))
    });
    if let Ok(Some(group)) = known {
        return Ok(group);
    }
    // From the end: who makes a `Pool` mostly begins at the front.
    let mut id = u16::MAX;
    let group = loop {
        match Group::new(ring, id, LONGEST + MESSAGE_HEAD as u32) {
            Err(error) if error.raw_os_error() == Some(libc::EEXIST) && id > 0 => id -= 1,
            group => break Rc::new(group?),
        }
    };
    // Without a place to note it, as the thread is ending, it is for this socket alone.
    let _ = GROUPS.try_with(|groups| groups.borrow_mut().push(Rc::downgrade(&group)));
    Ok(group)
}

/// Copy as much of `bytes` to `buf` as it has room for, which is then what it holds.
fn fill<B: IoBufMut<By>, By: 'static>(buf: &mut B, bytes: &[u8]) -> usize {
    let len = bytes.len().min(buf.bytes_total());
    // SAFETY: `IoBufMut` promises that much writable memory, which nobody else has. So these are initialized then.
    unsafe {
        buf.write_ptr().copy_from_nonoverlapping(bytes.as_ptr(), len);
        buf.set_init(len);
    }
    len
}

impl Socket<Fed<std::net::UdpSocket, Datagrams>> {
    /// Receive a message, or with `MSG_PEEK` look at it, by the way that the settings and the mode of the socket want.
    async fn receive<B: IoBufMut<By>, By: 'static>(&self, mut buf: B, flags: i32) -> BufResult<(usize, Address), B> {
        let end = self.read_end();
        if !self.0.ring.settings().udp_recv_from_multishot {
            return self.recv_from_until(end, buf, flags).await;
        }
        let take = |ready: &mut VecDeque<Datagram>| {
            if flags & libc::MSG_PEEK != 0 { ready.front().map(Datagram::copy) } else { ready.pop_front() }
        };
        let next = if self.non_blocking() {
            // What the entry still has to tell of is passed over, and comes with a later call.
            match self.0.std.waiting(take) {
                Some(came) => came.map(Next::Came),
                None => return self.recv_from_until(end, buf, flags).await,
            }
        } else {
            self.0.std.next(end, take).await
        };
        match next {
            Ok(Next::Came(message)) => {
                let len = fill(&mut buf, &message.bytes);
                (Ok((len, message.from.clone())), buf)
            }
            Ok(Next::Ordinary(_ordinary)) => self.recv_from_until(end, buf, flags).await,
            Err(error) => (Err(error), buf),
        }
    }

    /// The same without the address.
    async fn receive_alone<B: IoBufMut<By>, By: 'static>(&self, buf: B, flags: i32) -> BufResult<usize, B> {
        if !self.0.ring.settings().udp_recv_from_multishot {
            return self.recv(buf, flags).await;
        }
        let (result, buf) = self.receive(buf, flags).await;
        (result.map(|(len, _)| len), buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_is_cut_to_the_room_of_the_buffer() {
        for (room, holds) in [(0, &b""[..]), (3, b"mes"), (7, b"message"), (20, b"message")] {
            let mut buf = Vec::with_capacity(room);
            buf.extend_from_slice(&b"old"[..room.min(3)]);
            assert_eq!(fill(&mut buf, b"message"), holds.len());
            assert_eq!(buf, holds);
        }
        assert_eq!(fill(&mut [1u8; 0].to_vec(), b""), 0);
    }
}
