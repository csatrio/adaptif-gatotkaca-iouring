//! A listener whose connections all come from one multishot entry.
//!
//! The entry belongs to a [`Feed`], which the ring keeps until the last completion. Connections wait there until a task takes them. It runs only
//! from the first `accept` on, and is stopped when too many wait.
//!
//! Tasks that wait are in a line, and a connection wakes the first. That one can be dropped before it runs, or take nothing. So whoever leaves
//! wakes the next if there is something to do ([`Feed::pass_on`]): to take a connection, or to start what has ended.
//!
//! If the entry cannot be started, mostly because every slot of the ring is taken, each task does an ordinary accept, which can wait for a slot.
//! Never both at once: a connection would wait here while the tasks wait for their own. So nobody is in line meanwhile.

use std::{
    cell::{OnceCell, RefCell},
    collections::VecDeque,
    fmt,
    future::poll_fn,
    io, mem,
    ops::Deref,
    os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd, RawFd},
    pin::Pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

use gk_ring_contracts::errors::RingError;
use gk_ring_core::{
    advanced::accept_multi,
    net::Address,
    ring::{Completion, Completions, Ends, Handle, Target, Token},
};
use gk_ring_timers::{Deadline, sleep_until};

use super::Socket;

/// A listener of the standard library.
pub(super) trait Listener: AsFd + AsRawFd + From<OwnedFd> + 'static {
    /// The connection, and the address of its peer.
    type Stream: From<OwnedFd>;
    type Peer;

    /// The accept of the standard library.
    fn accept_std(&self) -> io::Result<(Self::Stream, Self::Peer)>;

    /// The address as the standard library has it.
    fn peer(address: Address) -> io::Result<Self::Peer>;
}

/// A listener of the standard library, and what a multishot accept brought for it.
pub(super) struct Listening<L> {
    std: L,
    accepts: Rc<Accepts>,
}

/// Who a connection is from.
pub(super) enum Peer<P> {
    Known(P),
    /// A multishot accept does not tell.
    Unasked,
}

/// What the descriptors of one listener share. Gone with the last of them.
struct Accepts(Rc<Feed>);

/// How an accept goes on.
enum Next {
    Connection(OwnedFd),
    /// With an ordinary one, for as long as this is kept.
    Ordinary(Ordinary),
}

/// Somebody does an ordinary accept.
struct Ordinary(Rc<Feed>);

struct Feed {
    ring: Handle,
    /// A descriptor of its own, so that the listener can be closed or given away while the entry is in flight.
    file: OnceCell<OwnedFd>,
    state: RefCell<State>,
}

struct State {
    /// The connections that nobody took yet, in order.
    ready: VecDeque<OwnedFd>,
    stage: Stage,
    /// How many ordinary accepts there are. The entry is not started meanwhile.
    ordinary: usize,
    /// The tasks that wait, each with its number.
    line: VecDeque<(u64, Waker)>,
    /// The last number that was given out.
    last: u64,
}

enum Stage {
    /// Nothing is in flight.
    Idle,
    Armed(Token),
    /// It is being cancelled, and its last completion is still to come.
    Stopping,
    /// It ended with this error, which the first task in line gets.
    Failed(io::Error),
}

impl<L: Listener> Socket<Listening<L>> {
    /// The next connection, by the way that the settings and the mode of the socket want. Waits for it until `end`.
    pub(super) async fn next(&self, end: Deadline) -> io::Result<(L::Stream, Peer<L::Peer>)> {
        let listening = &self.0.std;
        if self.non_blocking() {
            if let Some(connection) = listening.waiting() {
                return Ok((connection.into(), Peer::Unasked));
            }
            // The kernel would wait all the same. This cannot.
            return listening.std.accept_std().map(|(stream, peer)| (stream, Peer::Known(peer)));
        }
        let _ordinary = if self.0.ring.settings().accept_multishot {
            match listening.next(end).await? {
                Next::Connection(connection) => return Ok((connection.into(), Peer::Unasked)),
                Next::Ordinary(ordinary) => Some(ordinary),
            }
        } else {
            None
        };
        let (stream, peer) = self.accept(end).await?;
        Ok((stream, Peer::Known(L::peer(peer)?)))
    }

    pub(super) fn try_clone(&self) -> io::Result<Self> {
        let shared = &self.0;
        Ok(Self::with(&shared.ring, shared.std.try_clone()?, shared.modes.clone()))
    }

    /// The listener of the standard library, if nobody else has it and nothing runs or waits here that would be lost.
    pub(super) fn into_listener(self) -> Result<L, Self> {
        if self.is_only_one() && !self.0.std.stop() {
            return Err(self);
        }
        self.into_std().map(|listening| listening.std)
    }
}

impl<L: Listener> Listening<L> {
    pub(super) fn new(ring: &Handle, std: L) -> Self {
        let state = State { ready: VecDeque::new(), stage: Stage::Idle, ordinary: 0, line: VecDeque::new(), last: 0 };
        let feed = Feed { ring: ring.clone(), file: OnceCell::new(), state: RefCell::new(state) };
        Self { std, accepts: Rc::new(Accepts(Rc::new(feed))) }
    }

    fn try_clone(&self) -> io::Result<Self> {
        Ok(Self { std: self.std.as_fd().try_clone_to_owned()?.into(), accepts: self.accepts.clone() })
    }

    /// Stop the entry, if no other descriptor uses it. Whether it is over, and nothing waits that it brought.
    fn stop(&self) -> bool {
        if Rc::strong_count(&self.accepts) > 1 {
            return true;
        }
        let feed = &self.accepts.0;
        feed.stop();
        let state = feed.state.borrow();
        state.ready.is_empty() && !state.is_running()
    }

    // OPTION: a connection that is there already, if there is one.
    fn waiting(&self) -> Option<OwnedFd> {
        self.accepts.0.state.borrow_mut().ready.pop_front()
    }

    /// The next connection. Waits for it until `end`, and then ends with `WouldBlock`.
    async fn next(&self, end: Deadline) -> io::Result<Next> {
        let mut waiter = Waiter { listener: self.std.as_fd(), feed: &self.accepts.0, place: 0 };
        let mut timer = sleep_until(&self.accepts.0.ring, end);
        poll_fn(|cx| {
            if let Poll::Ready(next) = waiter.poll(cx) {
                return Poll::Ready(next);
            }
            if end == Deadline::Never {
                return Poll::Pending;
            }
            Pin::new(&mut timer).poll(cx).map(|over| match over {
                Ok(()) => Err(RingError::WouldBlock.into()),
                Err(closed) => Err(closed),
            })
        })
        .await
    }
}

/// All that has nothing to do with accepting is the listener of the standard library.
impl<L> Deref for Listening<L> {
    type Target = L;

    fn deref(&self) -> &L {
        &self.std
    }
}

impl<L: AsRawFd> AsRawFd for Listening<L> {
    fn as_raw_fd(&self) -> RawFd {
        self.std.as_raw_fd()
    }
}

impl<L: AsFd> AsFd for Listening<L> {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.std.as_fd()
    }
}

impl<L: fmt::Debug> fmt::Debug for Listening<L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.std.fmt(f)
    }
}

impl Drop for Accepts {
    fn drop(&mut self) {
        // What waits is closed with the feed: at once, or by its last completion.
        self.0.stop();
    }
}

impl State {
    fn is_running(&self) -> bool {
        matches!(self.stage, Stage::Armed(_) | Stage::Stopping)
    }
}

impl Feed {
    /// Start the entry.
    fn arm(self: &Rc<Self>, listener: BorrowedFd<'_>) -> io::Result<()> {
        let file = match self.file.get() {
            Some(file) => file.as_raw_fd(),
            None => {
                let file = listener.try_clone_to_owned()?;
                self.file.get_or_init(|| file).as_raw_fd()
            }
        };
        let entry = accept_multi(&self.ring, Target::Fd(file), 0);
        // SAFETY: it points to nothing, and the owner keeps the file open. A multishot entry has one last completion.
        let token = unsafe { self.ring.start_entries([entry], Ends::Each, self.clone()) }?;
        // Nothing completed yet: only the scheduler tells of it, later.
        self.state.borrow_mut().stage = Stage::Armed(token);
        Ok(())
    }

    /// Have the kernel end the entry, if it runs.
    fn stop(&self) {
        let token = {
            let mut state = self.state.borrow_mut();
            let Stage::Armed(token) = state.stage else { return };
            state.stage = Stage::Stopping;
            token
        };
        self.ring.cancel_or_later(token);
    }

    /// Wake the first in line, if it has something to do: a connection waits, or the entry has ended.
    fn pass_on(&self) {
        let first = {
            let mut state = self.state.borrow_mut();
            if state.ready.is_empty() && state.is_running() {
                return;
            }
            state.line.pop_front()
        };
        if let Some((_, waker)) = first {
            waker.wake();
        }
    }
}

impl Completions for Feed {
    fn completed(&self, completion: Completion) {
        // SAFETY: the result of an accept is a new descriptor.
        let came = completion.result().map(|fd| unsafe { OwnedFd::from_raw_fd(fd as RawFd) });
        let full = {
            let mut state = self.state.borrow_mut();
            let mut stage = Stage::Idle;
            match came {
                Ok(connection) => state.ready.push_back(connection),
                // Stopped by us or by the end of the ring, which the next start tells, or by a signal.
                Err(error) if [Some(libc::ECANCELED), Some(libc::EINTR)].contains(&error.raw_os_error()) => {}
                // Nobody asked: whoever does next finds out how it is then.
                Err(_) if state.line.is_empty() || !state.ready.is_empty() => {}
                Err(error) => stage = Stage::Failed(error),
            }
            if completion.last {
                // With a connection, if the completion queue was full.
                state.stage = stage;
            }
            state.ready.len() >= self.ring.settings().accept_ahead as usize
        };
        if full {
            self.stop();
        }
        self.pass_on();
    }
}

impl Drop for Ordinary {
    fn drop(&mut self) {
        self.0.state.borrow_mut().ordinary -= 1;
    }
}

/// A task that accepts.
struct Waiter<'a> {
    listener: BorrowedFd<'a>,
    feed: &'a Rc<Feed>,
    /// Its number in the line, 0 before it has one.
    place: u64,
}

impl Waiter<'_> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Next>> {
        let feed = self.feed;
        let mut stored = false;
        loop {
            let mut state = feed.state.borrow_mut();
            if let Some(connection) = state.ready.pop_front() {
                return Poll::Ready(Ok(Next::Connection(connection)));
            }
            match mem::replace(&mut state.stage, Stage::Idle) {
                Stage::Failed(error) => return Poll::Ready(Err(error)),
                Stage::Idle => {
                    let start = state.ordinary == 0;
                    drop(state);
                    if !start || feed.arm(self.listener).is_err() {
                        // It says what is wrong, if it is not only a slot that is missing.
                        feed.state.borrow_mut().ordinary += 1;
                        return Poll::Ready(Ok(Next::Ordinary(Ordinary(feed.clone()))));
                    }
                }
                running => {
                    state.stage = running;
                    let place = self.place;
                    if state.line.iter().any(|(number, waker)| *number == place && (stored || waker.will_wake(cx.waker()))) {
                        return Poll::Pending;
                    }
                    drop(state);
                    // Code of the executor, which can drive the ring: called while nothing is borrowed, and looked at again after.
                    let waker = cx.waker().clone();
                    let old = self.stand_in_line(waker);
                    drop(old);
                    stored = true;
                }
            }
        }
    }

    /// Keep `waker` at the place of this one, or at the end of the line if it has none any more. Returns the waker that was there.
    fn stand_in_line(&mut self, waker: Waker) -> Waker {
        let mut state = self.feed.state.borrow_mut();
        if let Some((_, old)) = state.line.iter_mut().find(|(number, _)| *number == self.place) {
            return mem::replace(old, waker);
        }
        state.last += 1;
        self.place = state.last;
        state.line.push_back((self.place, waker));
        Waker::noop().clone()
    }
}

impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        let feed = self.feed;
        let waker = {
            let mut state = feed.state.borrow_mut();
            let place = state.line.iter().position(|(number, _)| *number == self.place);
            place.map(|index| state.line.remove(index))
        };
        drop(waker);
        feed.pass_on();
    }
}
