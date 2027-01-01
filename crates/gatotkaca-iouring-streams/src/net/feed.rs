//! A socket for which one multishot entry brings what comes: the connections of a listener, the messages of a UDP socket.
//!
//! The entry belongs to a [`Feed`], which the ring keeps until the last completion. What came waits there until a task takes it. It runs only
//! from the first call on, and is stopped when too much waits.
//!
//! Tasks that wait are in a line, and what comes wakes the first. That one can be dropped before it runs, or take nothing. So whoever leaves
//! wakes the next if there is something to do ([`Feed::pass_on`]): to take what is there, or to start what has ended.
//!
//! If the entry cannot be started, mostly because every slot of the ring is taken, each task does an ordinary operation, which can wait for a
//! slot. Never both at once: something would wait here while the tasks wait for their own. So nobody is in line meanwhile.
//!
//! While nobody is in line, the entry offers its slot to the scheduler, which has it stopped if an operation waits for one ([`Idle`]).

use std::{
    cell::{OnceCell, RefCell},
    collections::VecDeque,
    fmt,
    future::poll_fn,
    io, mem,
    ops::Deref,
    os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd, RawFd},
    pin::pin,
    rc::Rc,
    task::{Context, Poll, Waker},
};

use gatotkaca_iouring_contracts::{
    builder::GkRingBuilder,
    completion::{Completion, Completions, Ends},
    errors::RingError,
    target::Target,
    work::{Idle, Place},
};
use gatotkaca_iouring_core::ring::{Handle, Token};
use gatotkaca_iouring_scheduler::timers::{Deadline, sleep_until};
use io_uring::squeue::Entry;

use super::Socket;

/// What the entry of a feed is, and what its completions bring.
///
/// # Safety
/// `entry` returns a multishot entry on `file`, which uses no other memory than what `self` has, where it stays while `self` lives and does not
/// move.
pub(super) unsafe trait Source: Default + 'static {
    /// One of what comes.
    type Item;
    /// Whether an error that nobody waits for is kept for who asks next. If not, that one finds out how it is then.
    const KEEPS_ERRORS: bool;

    /// How many may wait before the entry is stopped.
    fn ahead(settings: &GkRingBuilder) -> u32;

    fn entry(&self, ring: &Handle, file: Target) -> io::Result<Entry>;

    /// Called once for each completion.
    fn came(&self, completion: &Completion) -> Came<Self::Item>;
}

/// What a completion brought.
pub(super) enum Came<T> {
    One(T),
    /// The entry was stopped, or has to be started again for another reason that is no error.
    Nothing,
    Failed(io::Error),
}

/// A socket `S` of the standard library, and what a multishot entry brought for it.
pub(super) struct Fed<S, K: Source> {
    std: S,
    users: Rc<Users<K>>,
}

/// What the descriptors of one socket share. Gone with the last of them.
struct Users<K: Source>(Rc<Feed<K>>);

/// How a call goes on.
pub(super) enum Next<T, K: Source> {
    Came(T),
    /// With an ordinary operation, for as long as this is kept.
    Ordinary(Ordinary<K>),
}

/// Somebody does an ordinary operation.
pub(super) struct Ordinary<K: Source>(Rc<Feed<K>>);

struct Feed<K: Source> {
    ring: Handle,
    source: K,
    /// A descriptor of its own, so that the socket can be closed or given away while the entry is in flight.
    file: OnceCell<OwnedFd>,
    state: RefCell<State<K::Item>>,
}

struct State<T> {
    /// What came and nobody took yet, in order.
    ready: VecDeque<T>,
    stage: Stage,
    /// How many ordinary operations there are. The entry is not started meanwhile.
    ordinary: usize,
    /// The tasks that wait, each with its number.
    line: VecDeque<(u64, Waker)>,
    /// The last number that was given out.
    last: u64,
    /// Where the entry stands that offers its slot. It can be needed again since.
    offer: Place,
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

impl<S: AsFd + AsRawFd + From<OwnedFd> + 'static, K: Source> Socket<Fed<S, K>> {
    pub(super) fn try_clone(&self) -> io::Result<Self> {
        let shared = &self.0;
        let std = shared.std.std.as_fd().try_clone_to_owned()?.into();
        Ok(Self::with(&shared.ring, Fed { std, users: shared.std.users.clone() }, shared.modes.clone()))
    }

    /// The socket of the standard library, if nobody else has it and nothing runs or waits here that would be lost.
    pub(super) fn into_unfed(self) -> Result<S, Self> {
        if self.is_only_one() && !self.0.std.stop() {
            return Err(self);
        }
        self.into_std().map(|fed| fed.std)
    }
}

impl<S: AsFd, K: Source> Fed<S, K> {
    pub(super) fn new(ring: &Handle, std: S) -> Self {
        let state = State { ready: VecDeque::new(), stage: Stage::Idle, ordinary: 0, line: VecDeque::new(), last: 0, offer: Place::New };
        let feed = Feed { ring: ring.clone(), source: K::default(), file: OnceCell::new(), state: RefCell::new(state) };
        Self { std, users: Rc::new(Users(Rc::new(feed))) }
    }

    /// Stop the entry, if no other descriptor uses it. Whether it is over, and nothing waits that it brought.
    fn stop(&self) -> bool {
        if Rc::strong_count(&self.users) > 1 {
            return true;
        }
        let feed = &self.users.0;
        feed.stop();
        let mut state = feed.state.borrow_mut();
        state.end_with(&feed.ring);
        state.ready.is_empty() && matches!(state.stage, Stage::Idle)
    }

    // OPTION: the error that waits for the next call, if there is one. It is taken by this.
    pub(super) fn kept_error(&self) -> Option<io::Error> {
        // One that is not kept belongs to a task that was woken for it.
        if K::KEEPS_ERRORS { self.waiting(|_| None::<()>)?.err() } else { None }
    }

    // OPTION: what `take` finds in what is there already, if there is something, or an error that waits.
    pub(super) fn waiting<T>(&self, take: impl Fn(&mut VecDeque<K::Item>) -> Option<T>) -> Option<io::Result<T>> {
        let mut state = self.users.0.state.borrow_mut();
        if let Some(came) = take(&mut state.ready) {
            return Some(Ok(came));
        }
        match mem::replace(&mut state.stage, Stage::Idle) {
            Stage::Failed(error) => Some(Err(error)),
            stage => {
                state.stage = stage;
                None
            }
        }
    }

    /// What `take` finds in what came, which is something as soon as anything is there: it can leave it there. Waits for that until `end`, and
    /// then ends with `WouldBlock`.
    pub(super) async fn next<T>(&self, end: Deadline, take: impl Fn(&mut VecDeque<K::Item>) -> Option<T>) -> io::Result<Next<T, K>> {
        let mut waiter = Waiter { socket: self.std.as_fd(), feed: &self.users.0, place: 0 };
        let mut timer = pin!(sleep_until(&self.users.0.ring, end));
        poll_fn(|cx| {
            if let Poll::Ready(next) = waiter.poll(cx, &take) {
                return Poll::Ready(next);
            }
            if end == Deadline::Never {
                return Poll::Pending;
            }
            timer.as_mut().poll(cx).map(|over| match over {
                Ok(()) => Err(RingError::WouldBlock.into()),
                Err(closed) => Err(closed),
            })
        })
        .await
    }
}

/// All that has nothing to do with the entry is the socket of the standard library.
impl<S, K: Source> Deref for Fed<S, K> {
    type Target = S;

    fn deref(&self) -> &S {
        &self.std
    }
}

impl<S: AsRawFd, K: Source> AsRawFd for Fed<S, K> {
    fn as_raw_fd(&self) -> RawFd {
        self.std.as_raw_fd()
    }
}

impl<S: AsFd, K: Source> AsFd for Fed<S, K> {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.std.as_fd()
    }
}

impl<S: fmt::Debug, K: Source> fmt::Debug for Fed<S, K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.std.fmt(f)
    }
}

impl<K: Source> Drop for Users<K> {
    fn drop(&mut self) {
        // What waits is closed with the feed: at once, or by its last completion.
        self.0.stop();
    }
}

impl<T> State<T> {
    fn is_running(&self) -> bool {
        matches!(self.stage, Stage::Armed(_) | Stage::Stopping)
    }

    /// If `ring` was closed while the entry was in flight, nothing tells of its end any more.
    fn end_with(&mut self, ring: &Handle) {
        if self.is_running() && ring.is_closed() {
            self.stage = Stage::Idle;
        }
    }
}

impl<K: Source> Feed<K> {
    /// Start the entry.
    fn arm(self: &Rc<Self>, socket: BorrowedFd<'_>) -> io::Result<()> {
        let file = match self.file.get() {
            Some(file) => file.as_raw_fd(),
            None => {
                let file = socket.try_clone_to_owned()?;
                self.file.get_or_init(|| file).as_raw_fd()
            }
        };
        let entry = self.source.entry(&self.ring, Target::Fd(file))?;
        // SAFETY: the owner keeps the file open, and the source in place, which has all else that it uses. A multishot entry has one last completion.
        let token = unsafe { self.ring.start_entries([entry], Ends::Each, self.clone()) }?;
        // Nothing completed yet: only the scheduler tells of it, later.
        self.state.borrow_mut().stage = Stage::Armed(token);
        Ok(())
    }

    /// Let others have the slot of the entry, if it runs and nobody waits for it.
    fn offer(self: &Rc<Self>) {
        {
            let state = self.state.borrow();
            if state.offer != Place::New || !state.line.is_empty() || !matches!(state.stage, Stage::Armed(_)) {
                return;
            }
        }
        let owner = Rc::downgrade(self);
        let place = self.ring.offer_slot(owner);
        self.state.borrow_mut().offer = place;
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

    /// Wake the first in line, if it has something to do: there is something to take, or the entry has ended. If nobody is there, that is also
    /// where an error ends which is not kept.
    fn pass_on(&self) {
        let first = {
            let mut state = self.state.borrow_mut();
            if state.ready.is_empty() && state.is_running() {
                return;
            }
            let first = state.line.pop_front();
            if first.is_none() && !K::KEEPS_ERRORS && matches!(state.stage, Stage::Failed(_)) {
                state.stage = Stage::Idle;
            }
            first
        };
        if let Some((_, waker)) = first {
            waker.wake();
        }
    }
}

impl<K: Source> Idle for Feed<K> {
    fn stop_if_idle(&self) -> bool {
        {
            let mut state = self.state.borrow_mut();
            match state.stage {
                Stage::Armed(_) if state.line.is_empty() => {}
                Stage::Stopping => return true,
                _ => {
                    state.offer = Place::New;
                    return false;
                }
            }
        }
        self.stop();
        true
    }
}

impl<K: Source> Completions for Feed<K> {
    fn completed(&self, completion: Completion) {
        let came = self.source.came(&completion);
        let (full, offer) = {
            let mut state = self.state.borrow_mut();
            let mut stage = Stage::Idle;
            match came {
                Came::One(one) => state.ready.push_back(one),
                Came::Failed(error) if K::KEEPS_ERRORS || (state.ready.is_empty() && !state.line.is_empty()) => {
                    stage = Stage::Failed(error)
                }
                Came::Nothing | Came::Failed(_) => {}
            }
            if completion.last {
                // Also with something, such as if the completion queue was full.
                state.stage = stage;
            }
            let offer = if completion.last { mem::take(&mut state.offer) } else { Place::New };
            (state.ready.len() >= K::ahead(self.ring.settings()) as usize, offer)
        };
        self.ring.withdraw_slot(offer);
        if full {
            self.stop();
        }
        self.pass_on();
    }

    /// No completion comes any more: the entry counts as ended. The first in line is woken and finds the ring closed, and as it leaves the
    /// line it wakes the next.
    fn closed(&self) {
        self.state.borrow_mut().end_with(&self.ring);
        self.pass_on();
    }
}

impl<K: Source> Drop for Ordinary<K> {
    fn drop(&mut self) {
        self.0.state.borrow_mut().ordinary -= 1;
    }
}

/// A task that waits.
struct Waiter<'a, K: Source> {
    socket: BorrowedFd<'a>,
    feed: &'a Rc<Feed<K>>,
    /// Its number in the line, 0 before it has one.
    place: u64,
}

impl<K: Source> Waiter<'_, K> {
    fn poll<T>(&mut self, cx: &mut Context<'_>, take: &impl Fn(&mut VecDeque<K::Item>) -> Option<T>) -> Poll<io::Result<Next<T, K>>> {
        let feed = self.feed;
        let mut stored = false;
        loop {
            let mut state = feed.state.borrow_mut();
            if let Some(came) = take(&mut state.ready) {
                return Poll::Ready(Ok(Next::Came(came)));
            }
            state.end_with(&feed.ring);
            match mem::replace(&mut state.stage, Stage::Idle) {
                Stage::Failed(error) => return Poll::Ready(Err(error)),
                Stage::Idle => {
                    // Nor while others wait for a slot, which the entry would keep.
                    let start = state.ordinary == 0 && !feed.ring.has_waiting();
                    drop(state);
                    if !start || feed.arm(self.socket).is_err() {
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

impl<K: Source> Drop for Waiter<'_, K> {
    fn drop(&mut self) {
        let feed = self.feed;
        let waker = {
            let mut state = feed.state.borrow_mut();
            let place = state.line.iter().position(|(number, _)| *number == self.place);
            place.map(|index| state.line.remove(index))
        };
        drop(waker);
        feed.pass_on();
        feed.offer();
    }
}
