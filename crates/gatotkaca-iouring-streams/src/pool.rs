//! Sockets, pipes and terminals: one multishot entry for all that comes, into buffers the kernel picks.

use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    fmt, io,
    mem::{self, ManuallyDrop},
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

use crate::ring_bytes::ForBytes;
use bytes::{Buf, BytesMut};
use gatotkaca_iouring_contracts::{
    buf::IoBufMut,
    builder::SqPoll,
    completion::{Completion, Completions, Ends},
    errors::RingError,
    target::{AsTarget, Target},
    work::{Idle, Place},
};
use gatotkaca_iouring_core::{
    advanced::{BufRingMemory, BufRingUse, read_multi, recv_msg_multi, recv_multi, register_buf_ring, unregister_buf_ring},
    fs,
    net::{self, Address},
    ring::{Handle, Op, Token, WhileAside},
};
use io_uring::{cqueue, squeue::Entry, types::RecvMsgOut};

use crate::{buffers::Buffers, net::MessageSocket, room::Room};

/// Buffers that the kernel picks from, for all receives of a ring to share: idle connections hold none. Cheap to clone.
///
/// It has at most [`pool_buffers`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.pool_buffers) of
/// [`pool_buffer_size`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.pool_buffer_size) bytes, and makes them when they are needed. A chunk that came and was not taken yet
/// keeps one. When all are in use, a stream goes on with an ordinary read into memory of its own, one at a time: it never waits for a
/// chunk that another task holds. So what comes faster than it is taken waits in the kernel, and the peer with it.
///
/// A stream takes a slot of the ring. Between two chunks it gives it up if an operation waits for one, such as the send of an answer (the setting
/// [`stop_idle_multishot`](gatotkaca_iouring_contracts::builder::GkRingBuilder#structfield.stop_idle_multishot)).
///
/// Make the buffers large enough for a whole message: one that comes in pieces costs a completion for each.
///
/// On a ring with [`SqPoll`] every chunk is such an ordinary read: the kernel can lose the end of a stream there otherwise (seen on Linux 7.0).
#[derive(Clone)]
pub struct Pool {
    shared: Rc<Group>,
}

pub(crate) struct Group {
    ring: Handle,
    id: u16,
    /// Freed only once the kernel does not know it any more.
    buffers: ManuallyDrop<RefCell<Buffers>>,
}

impl Pool {
    /// Make the buffers and register them with `ring` as the group `group`: any number that no other group of this ring has, or the error
    /// is `EEXIST`. If the setting `pool_buffers` is not a power of two up to 32768, it is `InvalidInput`.
    pub fn new(ring: &Handle, group: u16) -> io::Result<Self> {
        Ok(Self { shared: Rc::new(Group::new(ring, group, ring.settings().pool_buffer_size)?) })
    }

    /// What comes on `socket`, until the peer ends the stream. It starts with the first call of `next`.
    ///
    /// On a socket for messages each chunk is one message, cut to the size of a buffer, and an empty one looks like the end, which anybody can
    /// send. A server takes [`recv_from`](Self::recv_from).
    pub fn recv<F: AsTarget + Clone>(&self, socket: &F) -> Receiver<F> {
        self.stream(socket, Kind::Recv)
    }

    /// The messages that come on `socket`, each with the address it is from. It starts with the first call of `next`, and has no end.
    ///
    /// A message can have [`MESSAGE_HEAD`] bytes less than a buffer has (`pool_buffer_size`): a longer one is cut, as with a buffer of your own.
    /// If a buffer has no more than those, it is the error `InvalidInput`.
    pub fn recv_from<F: MessageSocket>(&self, socket: &F) -> io::Result<Messages<F>> {
        if self.shared.buffers.borrow().size() <= MESSAGE_HEAD {
            return Err(RingError::InvalidArgument.into());
        }
        Ok(Messages { chunks: self.stream(socket, Kind::RecvFrom(Head::new())) })
    }

    /// What can be read from `file`, from its own position on: a pipe or a terminal. One with an end, such as a file on a disk, is
    /// refused by the kernel with `EBADFD`: use [`read_file`](crate::read_file).
    pub fn read<F: AsTarget + Clone>(&self, file: &F) -> Receiver<F> {
        self.stream(file, Kind::Read)
    }

    fn stream<F: AsTarget + Clone>(&self, file: &F, kind: Kind) -> Receiver<F> {
        let state = RefCell::new(State {
            ready: VecDeque::new(),
            stage: Stage::Idle,
            more_behind: 0,
            waker: Waker::noop().clone(),
            waits: false,
            offer: Place::New,
        });
        let feed = Feed { group: self.shared.clone(), file: file.clone(), kind, state, gone: Cell::new(false) };
        Receiver {
            feed: Rc::new(feed),
            once: Once::None,
            from: Address::Other(0),
            chunk: BytesMut::new(),
            spare: BytesMut::new(),
            lent: false,
        }
    }
}

impl fmt::Debug for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pool").field("group", &self.shared.id).finish_non_exhaustive()
    }
}

impl Group {
    /// Make the buffers, of `size` bytes, and register them as the group `id`.
    pub(crate) fn new(ring: &Handle, id: u16, size: u32) -> io::Result<Self> {
        let settings = ring.settings();
        let mut buffers = Buffers::new(settings.pool_buffers, settings.pool_ready, size)?;
        let memory = BufRingMemory::Own(buffers.entries());
        // SAFETY: the ring of the group has room for that many. It and the buffers in it are freed only after the group was unregistered or the
        // ring closed (`Group::drop`), and each stream keeps the group until its last completion.
        unsafe { register_buf_ring(ring, id, buffers.count(), memory, BufRingUse::Whole) }?;
        // With a thread of the kernel a multishot receive can miss the end of a stream and then never ends (`docs/GOTCHAS.md`). Without buffers
        // none is started: each chunk is then an ordinary read, which finds the end whenever it looks.
        if settings.sq_poll == SqPoll::Off {
            buffers.fill();
        }
        Ok(Self { ring: ring.clone(), id, buffers: ManuallyDrop::new(RefCell::new(buffers)) })
    }

    pub(crate) fn id(&self) -> u16 {
        self.id
    }

    pub(crate) fn ring(&self) -> &Handle {
        &self.ring
    }

    /// Whether the kernel has a buffer, as far as is known.
    pub(crate) fn any_free(&self) -> bool {
        self.buffers.borrow().any_free()
    }

    /// The kernel found no buffer.
    pub(crate) fn ran_dry(&self) {
        self.buffers.borrow_mut().ran_dry();
    }

    /// The buffer that `completion` names, if it does, with what the kernel wrote there. To be given back with [`give`](Self::give).
    pub(crate) fn filled(&self, completion: &Completion) -> Option<BytesMut> {
        let id = cqueue::buffer_select(completion.flags)?;
        // UNWRAP: does not panic. An error brings no bytes.
        let len = completion.result().map_or(0, |n| n as usize);
        // SAFETY: the kernel says so with this completion. Nothing is started with a group but by this crate, which asks once for each.
        Some(unsafe { self.buffers.borrow_mut().take(id, len) })
    }

    pub(crate) fn give(&self, buf: BytesMut) {
        self.buffers.borrow_mut().give(buf);
    }
}

impl Drop for Group {
    fn drop(&mut self) {
        // No stream is in flight: each would keep the group.
        match unregister_buf_ring(&self.ring, self.id) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotConnected => {} // The ring is closed, and the group gone with it.
            // The kernel still knows the memory: leak it.
            Err(_) => return,
        }
        // SAFETY: this is the only place that drops it, and it is not used after.
        unsafe { ManuallyDrop::drop(&mut self.buffers) };
    }
}

/// Room for any address.
const ADDRESS: usize = size_of::<libc::sockaddr_storage>();

/// How many bytes of a buffer the kernel takes for itself and for the address, before each message of [`Pool::recv_from`].
pub const MESSAGE_HEAD: usize = 16 + ADDRESS;

/// What a receive of messages with their addresses is asked with: how much room these get. The kernel reads it when the entry is submitted.
pub(crate) struct Head(libc::msghdr);

impl Head {
    pub(crate) fn new() -> Self {
        // SAFETY: integers and pointers only, for which zero is a value.
        let mut header: libc::msghdr = unsafe { mem::zeroed() };
        header.msg_namelen = ADDRESS as libc::socklen_t;
        Self(header)
    }

    /// The entry, which points to this.
    pub(crate) fn entry(&self, socket: Target, group: u16) -> Entry {
        recv_msg_multi(socket, &self.0, group, 0)
    }

    /// Leave only the message in `chunk`, which the kernel wrote for such an entry. Returns the address before it.
    pub(crate) fn open(&self, chunk: &mut BytesMut) -> Result<Address, RingError> {
        // The kernel always writes the head.
        let Ok(message) = RecvMsgOut::parse(chunk, &self.0) else { return Err(RingError::InvalidArgument) };
        let from = Address::from_bytes(message.name_data());
        chunk.advance(MESSAGE_HEAD);
        Ok(from)
    }
}

/// Which operation a stream is made of.
enum Kind {
    Recv,
    Read,
    /// Messages with their addresses.
    RecvFrom(Head),
}

/// What the ring and a [`Receiver`] share: the ring keeps it until the last completion.
struct Feed<F> {
    group: Rc<Group>,
    file: F,
    kind: Kind,
    state: RefCell<State>,
    /// The receiver was dropped: nobody takes the chunks.
    gone: Cell<bool>,
}

/// After how many completions with more behind them an entry is renewed. The kernel receives so often in a row (`MULTISHOT_MAX_RETRY`), and
/// queues the entry again then: if what is left comes together with the end of a Unix stream, it takes the last bytes and never looks for the
/// end (Linux 7.0, `docs/GOTCHAS.md`). A new entry does. More than the kernel's number would be too late.
const RENEW_AFTER: u32 = 32;

struct State {
    /// What came and was not taken, in order.
    ready: VecDeque<BytesMut>,
    stage: Stage,
    /// How many completions of the entry said that more is there. The kernel counts the same, also over many bursts.
    more_behind: u32,
    /// The task that waits, or one that does nothing.
    waker: Waker,
    /// A task waits for the next chunk: a call of `next` runs.
    waits: bool,
    /// Where the entry stands that offers its slot. It can be needed again since.
    offer: Place,
}

impl State {
    /// The waker of the task that waits. One that does nothing takes its place.
    fn take_waker(&mut self) -> Waker {
        mem::replace(&mut self.waker, Waker::noop().clone())
    }
}

/// Whether an entry is to be cancelled, for a new one to take its place.
enum Renew {
    No,
    Entry(Token),
}

/// How a stream goes on once `ready` is empty.
enum Stage {
    /// Nothing is in flight.
    Idle,
    /// The multishot entry is.
    Armed(Token),
    /// The kernel found no buffer for it, and ended it.
    NoBuffer,
    /// The stream is over.
    Ended,
    Failed(io::Error),
}

impl<F: AsTarget> Completions for Feed<F> {
    fn completed(&self, completion: Completion) {
        let result = completion.result();
        if let Some(chunk) = self.group.filled(&completion) {
            if chunk.is_empty() || self.gone.get() {
                self.group.give(chunk);
            } else {
                self.state.borrow_mut().ready.push_back(chunk);
            }
        }
        let (waker, renew, offer) = {
            let mut state = self.state.borrow_mut();
            let mut renew = Renew::No;
            if cqueue::sock_nonempty(completion.flags) {
                state.more_behind = state.more_behind.saturating_add(1);
            }
            if completion.last {
                state.stage = match result {
                    // Never of a message: even an empty one comes with its head.
                    Ok(0) => Stage::Ended,
                    // Such as when the completion queue was full, or with an empty message.
                    Ok(_) => Stage::Idle,
                    Err(error) if error.raw_os_error() == Some(libc::ENOBUFS) => {
                        self.group.ran_dry();
                        Stage::NoBuffer
                    }
                    // To be renewed. Or the ring closes, which the next start tells.
                    Err(error) if error.raw_os_error() == Some(libc::ECANCELED) => Stage::Idle,
                    Err(error) => Stage::Failed(error),
                };
            } else if state.more_behind >= RENEW_AFTER
                && !cqueue::sock_nonempty(completion.flags)
                && let Stage::Armed(token) = state.stage
            {
                renew = Renew::Entry(token);
            }
            let offer = if completion.last { mem::take(&mut state.offer) } else { Place::New };
            (state.take_waker(), renew, offer)
        };
        self.group.ring.withdraw_slot(offer);
        if let Renew::Entry(token) = renew {
            self.group.ring.cancel_or_later(token);
        }
        waker.wake();
    }

    /// No completion comes any more. The task that waits finds the ring closed, and its start says so.
    fn closed(&self) {
        let waker = self.state.borrow_mut().take_waker();
        waker.wake();
    }
}

impl<F: AsTarget> Idle for Feed<F> {
    fn stop_if_idle(&self) -> bool {
        let token = {
            let mut state = self.state.borrow_mut();
            match state.stage {
                Stage::Armed(token) if !state.waits => token,
                // It was cancelled with its receiver.
                _ if self.gone.get() => return true,
                _ => {
                    state.offer = Place::New;
                    return false;
                }
            }
        };
        self.group.ring.cancel_or_later(token);
        true
    }
}

/// A call that waits for the next chunk. The stream needs its entry until this is dropped.
struct Waits<'a, F: AsTarget + Clone>(&'a mut Receiver<F>);

impl<F: AsTarget + Clone> Drop for Waits<'_, F> {
    fn drop(&mut self) {
        match &mut self.0.once {
            Once::None => {}
            Once::Read(op) => op.set_aside(WhileAside::MayStop),
            Once::Recv(op) => op.set_aside(WhileAside::MayStop),
            Once::RecvFrom(op) => op.set_aside(WhileAside::MayStop),
        }
        let feed = &self.0.feed;
        let (was, offers) = {
            let mut state = feed.state.borrow_mut();
            state.waits = false;
            // Nobody is to be woken for a call that is over: the stream keeps nothing of its task.
            let was = state.take_waker();
            (was, state.offer == Place::New && matches!(state.stage, Stage::Armed(_)))
        };
        // Code of the executor: while nothing is borrowed.
        drop(was);
        if !offers {
            return;
        }
        let owner = Rc::downgrade(feed);
        let place = feed.group.ring.offer_slot(owner);
        feed.state.borrow_mut().offer = place;
    }
}

/// An ordinary read or receive, into memory of its own.
enum Once<F: AsTarget> {
    None,
    Read(Op<fs::Read<F, Room, ForBytes>>),
    Recv(Op<net::Recv<F, Room, ForBytes>>),
    RecvFrom(Op<net::RecvFrom<F, Room, ForBytes>>),
}

/// The chunks that come on one socket, pipe or terminal: see [`Pool`]. Dropping it cancels the receive; what came and was not taken is
/// lost.
pub struct Receiver<F: AsTarget + Clone> {
    feed: Rc<Feed<F>>,
    once: Once<F>,
    /// Who the last message is from that an ordinary receive brought.
    from: Address,
    /// The last chunk handed out.
    chunk: BytesMut,
    /// Memory for an ordinary read.
    spare: BytesMut,
    /// `chunk` is one of the pool that was not given back yet, also if its bytes were taken.
    lent: bool,
}

impl<F: AsTarget + Clone> Receiver<F> {
    /// The next chunk, never an empty one, or `None` at the end. It is lent until the following call: see the [crate](crate).
    ///
    /// After an error the following call tries again. A future that is dropped before it ended lost nothing.
    pub async fn next(&mut self) -> io::Result<Option<&mut BytesMut>> {
        self.give_back();
        let came = self.came().await?;
        Ok(if came { Some(&mut self.chunk) } else { None })
    }

    /// Whether a chunk came, which is then in `chunk`, or the end.
    async fn came(&mut self) -> io::Result<bool> {
        self.feed.state.borrow_mut().waits = true;
        let waits = Waits(self);
        std::future::poll_fn(|cx| waits.0.poll_next(cx)).await
    }

    /// Hand every chunk to `handler` until the end, the first error of the stream or one of the handler: a task of its own.
    pub async fn for_each<E: From<io::Error>>(mut self, mut handler: impl AsyncFnMut(&mut BytesMut) -> Result<(), E>) -> Result<(), E> {
        while let Some(chunk) = self.next().await? {
            handler(chunk).await?;
        }
        Ok(())
    }

    fn give_back(&mut self) {
        let chunk = mem::take(&mut self.chunk);
        if mem::take(&mut self.lent) {
            self.feed.group.give(chunk);
        } else if chunk.capacity() > 0 {
            self.spare = chunk;
        }
    }

    /// Whether a chunk came, which is then in `chunk`.
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<bool>> {
        let mut registered = false;
        let messages = matches!(self.feed.kind, Kind::RecvFrom(_));
        loop {
            let polled = match &mut self.once {
                Once::None => match self.poll_feed(cx, &mut registered) {
                    Some(poll) => return poll,
                    None => continue,
                },
                Once::Read(op) => Pin::new(op).poll(cx),
                Once::Recv(op) => Pin::new(op).poll(cx),
                Once::RecvFrom(op) => Pin::new(op).poll(cx).map(|(result, buf)| {
                    let len = result.map(|(len, from)| {
                        self.from = from;
                        len
                    });
                    (len, buf)
                }),
            };
            let Poll::Ready((result, buf)) = polled else {
                if !self.feed.group.ring.is_closed() {
                    return Poll::Pending;
                }
                // The ring was closed before the kernel was done with it: nothing tells of its end any more. It is given up, with its memory, which
                // the kernel may still use, and the start that follows says what is wrong.
                self.once = Once::None;
                continue;
            };
            self.once = Once::None;
            if matches!(&result, Err(error) if crate::net::is_stopped(error)) {
                // It was stopped while nobody waited for it, for another that waits for a slot. Or by the end of the ring, which the next start tells.
                self.spare = buf.into_inner();
                continue;
            }
            let came = result? > 0 || messages;
            if came {
                self.chunk = buf.into_inner();
            } else {
                self.feed.state.borrow_mut().stage = Stage::Ended;
            }
            return Poll::Ready(Ok(came));
        }
    }

    // OPTION: `None` is to look again, after something was started or the waker noted.
    fn poll_feed(&mut self, cx: &mut Context<'_>, registered: &mut bool) -> Option<Poll<io::Result<bool>>> {
        let mut state = self.feed.state.borrow_mut();
        if let Some(chunk) = state.ready.pop_front() {
            (self.chunk, self.lent) = (chunk, true);
            return Some(Poll::Ready(Ok(true)));
        }
        match mem::replace(&mut state.stage, Stage::Idle) {
            // If the ring was closed meanwhile, nothing tells of its end any more: as after that, another start says what is wrong.
            Stage::Armed(token) if !self.feed.group.ring.is_closed() => {
                state.stage = Stage::Armed(token);
                if *registered || state.waker.will_wake(cx.waker()) {
                    return Some(Poll::Pending);
                }
                drop(state);
                // Code of the executor, which can drive the ring: called while nothing is borrowed, and looked at again after.
                let waker = cx.waker().clone();
                let was = mem::replace(&mut self.feed.state.borrow_mut().waker, waker);
                drop(was);
                *registered = true;
            }
            Stage::Ended => {
                state.stage = Stage::Ended;
                return Some(Poll::Ready(Ok(false)));
            }
            Stage::Failed(error) => return Some(Poll::Ready(Err(error))),
            stage => {
                drop(state);
                // Without a buffer the kernel would only end it again. Starting it fails mostly because no slot of the ring is free.
                // An ordinary operation can wait for one, or says what is wrong. While others wait for a slot, the entry would keep it from them.
                let free = matches!(stage, Stage::Idle) && self.feed.group.any_free() && !self.feed.group.ring.has_waiting();
                if !free || self.arm().is_err() {
                    match self.start_once() {
                        Ok(once) => self.once = once,
                        Err(error) => return Some(Poll::Ready(Err(error))),
                    }
                }
            }
        }
        None
    }

    fn arm(&self) -> io::Result<()> {
        let (feed, ring) = (&self.feed, &self.feed.group.ring);
        let (target, group) = (feed.file.target(), feed.group.id);
        let entry = match &feed.kind {
            Kind::Recv => recv_multi(target, group, 0),
            Kind::Read => read_multi(target, group),
            Kind::RecvFrom(head) => head.entry(target, group),
        };
        // SAFETY: the owner keeps the file open, the header in place and the group registered. A multishot entry has one last completion.
        let token = unsafe { ring.start_entries([entry], Ends::Each, feed.clone()) }?;
        // Nothing completed yet: only the scheduler tells of it, later.
        let mut state = feed.state.borrow_mut();
        (state.stage, state.more_behind) = (Stage::Armed(token), 0);
        Ok(())
    }

    fn start_once(&mut self) -> io::Result<Once<F>> {
        let mut buf = mem::take(&mut self.spare);
        let (feed, ring) = (&self.feed, &self.feed.group.ring);
        buf.clear();
        let size = feed.group.buffers.borrow().size();
        // As much of a message as a buffer of the pool has room for.
        let size = if let Kind::RecvFrom(_) = feed.kind { size - MESSAGE_HEAD } else { size };
        buf.reserve(size);
        // It can have more room than was asked for.
        let buf = buf.into_slice_mut(..size)?;
        Ok(match &feed.kind {
            Kind::RecvFrom(_) => Once::RecvFrom(net::recv_from(ring, &feed.file, buf, 0)),
            Kind::Recv => Once::Recv(net::recv(ring, &feed.file, buf, 0)),
            Kind::Read => Once::Read(fs::read(ring, &feed.file, buf)),
        })
    }
}

impl<F: AsTarget + Clone> Drop for Receiver<F> {
    fn drop(&mut self) {
        self.give_back();
        self.feed.gone.set(true);
        let (stage, ready, waker) = {
            let mut state = self.feed.state.borrow_mut();
            let waker = state.take_waker();
            (mem::replace(&mut state.stage, Stage::Ended), mem::take(&mut state.ready), waker)
        };
        for chunk in ready {
            self.feed.group.give(chunk);
        }
        if let Stage::Armed(token) = stage {
            self.feed.group.ring.cancel_or_later(token);
        }
        drop(waker);
    }
}

impl<F: AsTarget + Clone> fmt::Debug for Receiver<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Receiver").field("group", &self.feed.group.id).finish_non_exhaustive()
    }
}

/// The messages that come on one socket, each with the address of its sender: see [`Pool::recv_from`]. Dropping it cancels the receive; what
/// came and was not taken is lost.
pub struct Messages<F: MessageSocket> {
    chunks: Receiver<F>,
}

impl<F: MessageSocket> Messages<F> {
    /// The next message, which can be empty, and the address it is from. It is lent until the following call: see the [crate](crate).
    ///
    /// After an error the following call tries again: a connected UDP socket has one if its peer does not listen. A future that is dropped before
    /// it ended lost nothing.
    pub async fn next(&mut self) -> io::Result<(&mut BytesMut, F::Address)> {
        let chunks = &mut self.chunks;
        chunks.give_back();
        // Always a message: they have no end.
        chunks.came().await?;
        let from = match &chunks.feed.kind {
            Kind::RecvFrom(head) if chunks.lent => head.open(&mut chunks.chunk)?,
            _ => mem::replace(&mut chunks.from, Address::Other(0)),
        };
        Ok((&mut chunks.chunk, F::address(from)?))
    }

    /// Hand every message to `handler` until the first error, of the socket or of the handler: a task of its own.
    pub async fn for_each<E: From<io::Error>>(
        mut self,
        mut handler: impl AsyncFnMut(&mut BytesMut, F::Address) -> Result<(), E>,
    ) -> Result<(), E> {
        loop {
            let (message, from) = self.next().await?;
            handler(message, from).await?;
        }
    }
}

impl<F: MessageSocket> fmt::Debug for Messages<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Messages").field("group", &self.chunks.feed.group.id).finish_non_exhaustive()
    }
}
