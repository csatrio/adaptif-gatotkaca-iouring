//! What an extension can do: the features of `advanced` for a whole ring, and another way to wait (docs/QA.md Q3, Q36).
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gk-ring-core/tests/common/mod.rs"]
mod common;

use std::{
    alloc::{Layout, alloc_zeroed, dealloc},
    cell::{Cell, RefCell},
    io::{self, Write as _},
    net::TcpStream,
    os::fd::AsRawFd,
    ptr::NonNull,
    rc::Rc,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    task::{Context, Wake, Waker},
    time::{Duration, Instant},
};

use common::*;
use gk_ring_contracts::{
    builder::{GkRingBuilder, SqPoll},
    completion::{Completion, Completions, Ends},
    target::{AsTarget, Target},
    work::Wait,
};
use gk_ring_core::{
    advanced::*,
    ring::{Handle, Ring},
};
use gk_ring_scheduler::{Extension, Round, Scheduler};
use gk_ring_utils::{GkRingArc, gk_ring_arc, gk_ring_arc_struct};
use io_uring::{cqueue, types::BufRingEntry};

/// A provided buffer ring: four buffers of 16 bytes. Buffers given back are published in one go, before the kernel is entered.
struct Buffers {
    memory: *mut u8,
    data: Box<[[u8; Buffers::SIZE]]>,
    tail: Cell<u16>,
    published: Cell<u16>,
}

/// The kernel wants the ring of buffers aligned to a page.
#[repr(align(4096))]
struct Page {
    _bytes: [u8; 4096],
}

impl Buffers {
    const GROUP: u16 = 7;
    const COUNT: u16 = 4;
    const SIZE: usize = 16;
    const LAYOUT: Layout = Layout::new::<Page>();

    fn new() -> Self {
        // SAFETY: the layout is not empty.
        let memory = unsafe { alloc_zeroed(Self::LAYOUT) };
        assert!(!memory.is_null());
        let data = vec![[0; Self::SIZE]; Self::COUNT.into()].into_boxed_slice();
        Self { memory, data, tail: Cell::new(0), published: Cell::new(0) }
    }

    fn give_back(&self, id: u16) {
        let slot = usize::from(self.tail.get() % Self::COUNT);
        // SAFETY: the slot is inside the page, and the kernel does not read it before the tail is published.
        let entry = unsafe { &mut *self.memory.cast::<BufRingEntry>().add(slot) };
        entry.set_addr(self.data[usize::from(id)].as_ptr() as u64);
        entry.set_len(Self::SIZE as u32);
        entry.set_bid(id);
        self.tail.set(self.tail.get().wrapping_add(1));
    }

    fn take(&self, completion: Completion) -> Test<Vec<u8>> {
        let id = cqueue::buffer_select(completion.flags).ok_or_else(|| Failure::missing("the buffer"))?;
        // SAFETY: the kernel is done with this buffer until it is given back.
        let bytes = unsafe { std::ptr::read_volatile(&self.data[usize::from(id)]) }[..completion.res as usize].to_vec();
        self.give_back(id);
        Ok(bytes)
    }
}

impl Extension for Buffers {
    fn attached(&self, ring: &Handle) -> io::Result<()> {
        (0..Self::COUNT).for_each(|id| self.give_back(id));
        let memory = NonNull::new(self.memory).ok_or(io::ErrorKind::OutOfMemory)?.cast();
        // SAFETY: the ring drops this extension, and with it the memory, after it is closed.
        unsafe { register_buf_ring(ring, Self::GROUP, Self::COUNT, BufRingMemory::Own(memory), BufRingUse::Whole) }
    }

    fn publish(&self) {
        if self.published.replace(self.tail.get()) != self.tail.get() {
            // SAFETY: the memory is a buffer ring, and every entry before the tail is written.
            unsafe { BufRingEntry::publish_tail(self.memory.cast(), self.tail.get()) };
        }
    }
}

impl Drop for Buffers {
    fn drop(&mut self) {
        // SAFETY: allocated in `new` with this layout; the ring is closed.
        unsafe { dealloc(self.memory, Self::LAYOUT) }
    }
}

#[test]
fn multishot_receive_into_provided_buffers() -> Test {
    receive_with(&Scheduler::build(&GkRingBuilder::new().entries(8), Buffers::new())?, |buffers| buffers)
}

/// Receive on a ring whose extension has `buffers` in it.
fn receive_with<X: Extension>(ring: &Scheduler<X>, buffers: fn(&X) -> &Buffers) -> Test {
    let (mut client, server) = tcp_pair()?;
    let entry = recv_multi(Target::Fd(server.as_raw_fd()), Buffers::GROUP, 0);
    let owner = Log::new(server);
    // SAFETY: the owner holds the socket, the extension the buffers; one last completion.
    unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }?;
    // More rounds than there are buffers: they do come back.
    for round in 0..10u8 {
        client.write_all(&[round; 5])?;
        owner.wait(ring, 1)?;
        let completion = owner.seen.borrow_mut().remove(0);
        assert_eq!(buffers(ring.extension()).take(completion)?, [round; 5]);
    }
    drop(client);
    owner.wait(ring, 1)?;
    assert_eq!(owner.seen(), [(0, 0, true)]);
    Ok(())
}

/// A stream whose receive starts again after it ended for want of buffers.
struct Stream {
    socket: TcpStream,
    seen: RefCell<Vec<Completion>>,
    ended: Cell<bool>,
    starts: Cell<u32>,
}

impl Completions for Stream {
    fn completed(&self, completion: Completion) {
        self.ended.set(completion.last);
        if completion.res != -libc::ENOBUFS {
            self.seen.borrow_mut().push(completion);
        }
    }
}

struct StartsAgain(Rc<Stream>);

impl Extension for StartsAgain {
    fn after_reap(&self, ring: &Handle, _round: Round) {
        // Once what came was taken, there are buffers again: they are published before the next entry goes to the kernel.
        if self.0.seen.borrow().is_empty() && self.0.ended.replace(false) {
            self.0.starts.set(self.0.starts.get() + 1);
            let entry = recv_multi(Target::Fd(self.0.socket.as_raw_fd()), Buffers::GROUP, 0);
            // SAFETY: the owner holds the socket, the other extension the buffers; one last completion.
            let started = unsafe { ring.start_entries([entry], Ends::Each, self.0.clone()) };
            assert!(started.is_ok(), "{started:?}");
        }
    }
}

#[test]
fn a_receive_starts_again_once_there_are_buffers() -> Test {
    let (mut client, socket) = tcp_pair()?;
    let stream = Rc::new(Stream { socket, seen: RefCell::default(), ended: Cell::new(true), starts: Cell::new(0) });
    let ring = Scheduler::build(&GkRingBuilder::new().entries(8), (Buffers::new(), StartsAgain(stream.clone())))?;
    // Far more than all buffers hold.
    let sent: Vec<u8> = (0..=255).collect();
    client.write_all(&sent)?;
    let (mut received, start) = (Vec::new(), Instant::now());
    while received.len() < sent.len() {
        assert!(start.elapsed() < Duration::from_secs(10), "only {} came", received.len());
        ring.park_timeout(Duration::from_millis(5))?;
        for completion in stream.seen.take() {
            received.extend(ring.extension().0.take(completion)?);
        }
    }
    assert_eq!(received, sent);
    assert!(stream.starts.get() > 1);
    Ok(())
}

#[test]
fn buffers_given_back_are_there_when_a_full_queue_is_submitted_early() -> Test {
    // Passed on by a tuple and by `Rc`; and the handle that starts knows nothing of the extension.
    let buffers = Rc::new(Buffers::new());
    let dynamic: Rc<dyn Extension> = buffers.clone();
    let ring = Scheduler::build(&GkRingBuilder::new().entries(4), ((), dynamic))?;
    let handle = Handle::clone(&ring);
    let (mut client, server) = tcp_pair()?;
    let target = Target::Fd(server.as_raw_fd());
    let owner = Log::new(server);
    // SAFETY: the owner holds the socket, the extension the buffers; one last completion.
    let receive = || unsafe { handle.start_entries([recv_multi(target, Buffers::GROUP, 0)], Ends::Each, owner.clone()) };
    receive()?;
    client.write_all(&[7; Buffers::SIZE * (Buffers::COUNT as usize + 2)])?;
    // Every buffer is used, and the receive ended for want of more.
    owner.wait(&ring, 5)?;
    assert_eq!(owner.seen()[4], (0, -libc::ENOBUFS, true));
    for completion in owner.seen.take().into_iter().take(4) {
        assert_eq!(buffers.take(completion)?, [7; Buffers::SIZE]);
    }
    // The queue gets full behind the new receive, so it goes to the kernel before the next round.
    receive()?;
    let nops: Vec<_> = (0..4).map(|_| handle.start(Nop)).collect();
    assert_eq!(buffers.published.get(), buffers.tail.get());
    owner.wait(&ring, 2)?;
    assert_eq!(owner.seen()[..2], [(0, 16, false); 2]);
    drop(nops);
    Ok(())
}

/// Keeps a handle, and tells when it is dropped.
struct Keeps(RefCell<Option<Handle>>, Rc<Cell<bool>>);

impl Extension for Keeps {
    fn attached(&self, ring: &Handle) -> io::Result<()> {
        self.0.replace(Some(ring.clone()));
        Ok(())
    }
}

impl Drop for Keeps {
    fn drop(&mut self) {
        self.1.set(true);
    }
}

#[test]
fn an_extension_goes_with_the_scheduler_whoever_has_a_handle() -> Test {
    let gone = Rc::new(Cell::new(false));
    let ring = Scheduler::build(&GkRingBuilder::new().entries(1), Keeps(RefCell::default(), gone.clone()))?;
    let handle = Handle::clone(&ring);
    let _queued = handle.start(Nop);
    drop(ring);
    assert!(gone.get());
    assert_eq!(kind(poll_ready(handle.start(Nop))?), Some(io::ErrorKind::NotConnected));
    Ok(())
}

/// The result of an operation that is done.
fn poll_ready<F: Future + Unpin>(mut op: F) -> Test<F::Output> {
    match poll_once(&mut op) {
        std::task::Poll::Ready(output) => Ok(output),
        std::task::Poll::Pending => Err(Failure::missing("the result")),
    }
}

/// A slot of the registered file table.
struct FixedFile(u32);

// SAFETY: the test keeps the slot filled.
unsafe impl AsTarget for FixedFile {
    fn target(&self) -> Target {
        Target::Fixed(self.0)
    }
}

/// One registered buffer, and a table for one file.
struct Registered(RefCell<Box<[u8; 64]>>);

impl Registered {
    fn new() -> Self {
        Self(RefCell::new(Box::new([0; 64])))
    }
}

impl Extension for Registered {
    fn attached(&self, ring: &Handle) -> io::Result<()> {
        register_files(ring, 1)?;
        register_buffers(ring, 1)?;
        // SAFETY: the ring drops this extension, and with it the memory, after it is closed.
        unsafe { set_buffer(ring, 0, self.0.borrow_mut().as_mut_ptr(), 64) }
    }
}

#[test]
fn registered_files_and_buffers() -> Test {
    read_with(&Scheduler::build(&GkRingBuilder::new().entries(8), Registered::new())?, |registered| registered)
}

/// Read on a ring whose extension has what is `registered` in it.
fn read_with<X: Extension>(ring: &Scheduler<X>, registered: fn(&X) -> &Registered) -> Test {
    let (reader, mut writer) = pipe()?;
    assert_eq!(set_files(ring, 0, &[reader.as_raw_fd()])?, 1);
    writer.write_all(b"fixed")?;
    // An ordinary operation accepts the registered file.
    let (result, buf) = block_on(ring, ring.start(Read(FixedFile(0), Vec::with_capacity(8))));
    assert_eq!((result?, buf.as_slice()), (5, &b"fixed"[..]));

    writer.write_all(b"buffer")?;
    let memory = registered(ring.extension()).0.borrow_mut().as_mut_ptr();
    let entry = read_fixed(Target::Fixed(0), 0, memory, 64, u64::MAX);
    let owner = Log::new(reader);
    // SAFETY: the owner holds the file, the extension the buffer; one completion.
    unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }?;
    owner.wait(ring, 1)?;
    assert_eq!((owner.seen()[0].1, &registered(ring.extension()).0.borrow()[..6]), (6, &b"buffer"[..]));
    Ok(())
}

gk_ring_arc_struct! {
    /// What the threads share: the wakers to wake, and what ends the sleep.
    struct Mailbox {
        wakers: Mutex<Vec<Waker>>,
        /// One while there are wakers.
        word: AtomicU32,
        /// The address of the ring, if it is told by message. Gone once the ring shuts down.
        address: Mutex<Option<InboxAddress>>,
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // UNWRAP: does not panic. A thread that panicked with the lock leaves a value that is still whole, so it is used.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Mailbox {
    fn new() -> GkRingArc<Self> {
        gk_ring_arc!(Mailbox { wakers: Mutex::default(), word: AtomicU32::new(0), address: Mutex::default() })
    }

    /// Hand `waker` to the thread of the ring, and end its sleep.
    fn wake(&self, waker: Waker) -> io::Result<()> {
        lock(&self.wakers).push(waker);
        // Whoever was first has told the ring already.
        if self.word.swap(1, SeqCst) == 1 {
            return Ok(());
        }
        match &*lock(&self.address) {
            Some(address) => address.post(0),
            None => {
                let flags = libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG;
                // SAFETY: only wakes who waits on the word.
                let woken = unsafe { libc::syscall(libc::SYS_futex, self.word.as_ptr(), flags, 1) };
                if woken < 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
            }
        }
    }

    /// Wake all that were handed over. Returns whether there were any.
    fn deliver(&self) -> bool {
        // First, so that a waker which comes now tells the ring anew.
        self.word.store(0, SeqCst);
        let wakers = std::mem::take(&mut *lock(&self.wakers));
        let some = !wakers.is_empty();
        wakers.into_iter().for_each(Waker::wake);
        some
    }
}

/// Wakes from other threads by a futex: a wait for it is in flight whenever the ring sleeps.
struct ByFutex(Rc<Armed>);

/// The wait.
struct Armed {
    on: Cell<bool>,
    shared: GkRingArc<Mailbox>,
}

impl Completions for Armed {
    fn completed(&self, _completion: Completion) {
        self.on.set(false);
    }
}

impl Extension for ByFutex {
    fn before_sleep(&self, ring: &Handle) -> bool {
        let sleep = !self.0.shared.deliver();
        if !self.0.on.replace(true) {
            const PRIVATE: u32 = 128;
            // If the word changed since, the wait ends at once.
            let entry = futex_wait(self.0.shared.word.as_ptr(), 0, PRIVATE);
            // SAFETY: the owner holds the word; one completion.
            let armed = unsafe { ring.start_entries([entry], Ends::Each, self.0.clone()) };
            assert!(armed.is_ok(), "{armed:?}");
        }
        sleep
    }
}

/// Wakes from other threads by message: nothing is in flight for it.
struct ByMessage(Rc<Inbox>);

struct Inbox(GkRingArc<Mailbox>);

impl Completions for Inbox {
    fn completed(&self, _completion: Completion) {
        self.0.deliver();
    }
}

impl Extension for ByMessage {
    fn attached(&self, ring: &Handle) -> io::Result<()> {
        let inbox = ring.open_inbox(self.0.clone())?;
        *lock(&self.0.0.address) = Some(InboxAddress::new(ring, inbox)?);
        Ok(())
    }

    fn shutdown(&self, _ring: &Handle) {
        // It would keep the ring open in the kernel.
        lock(&self.0.0.address).take();
    }
}

fn by_message() -> (ByMessage, GkRingArc<Mailbox>) {
    let shared = Mailbox::new();
    (ByMessage(Rc::new(Inbox(shared.clone()))), shared)
}

/// Another thread wakes a task of `ring` a few times while that sleeps.
fn wake_from_another_thread<X: Extension>(ring: &Scheduler<X>, shared: &GkRingArc<Mailbox>) -> Test {
    for _ in 0..3 {
        // The task shares only a flag with the thread, never the ring.
        let done = Arc::new(Flag::default());
        let start = Instant::now();
        let thread = std::cell::OnceCell::new();
        block_on(
            ring,
            std::future::poll_fn(|cx: &mut Context<'_>| {
                if done.0.load(SeqCst) {
                    return std::task::Poll::Ready(());
                }
                let (done, shared, waker) = (done.clone(), shared.clone(), cx.waker().clone());
                thread.get_or_init(|| {
                    std::thread::spawn(move || {
                        std::thread::sleep(Duration::from_millis(20));
                        done.wake();
                        shared.wake(waker)
                    })
                });
                std::task::Poll::Pending
            }),
        );
        assert!((20..5000).contains(&start.elapsed().as_millis()));
        join(thread.into_inner().ok_or_else(|| Failure::missing("the thread"))?)??;
    }
    Ok(())
}

#[test]
fn wakes_from_another_thread_by_futex() -> Test {
    let shared = Mailbox::new();
    let extension = ByFutex(Rc::new(Armed { on: Cell::new(false), shared: shared.clone() }));
    wake_from_another_thread(&Scheduler::build(&GkRingBuilder::new().entries(8), extension)?, &shared)
}

#[test]
fn wakes_from_another_thread_by_message() -> Test {
    let (extension, shared) = by_message();
    let ring = Scheduler::build(&GkRingBuilder::new().entries(8), extension)?;
    wake_from_another_thread(&ring, &shared)?;
    drop(ring);
    assert!(lock(&shared.address).is_none());
    Ok(())
}

/// Has a thread of the kernel take the entries, and wants room for many completions.
struct Polled {
    idle: Duration,
}

impl Extension for Polled {
    fn settings(&self, configured: GkRingBuilder) -> GkRingBuilder {
        let completions = configured.completions.max(4096);
        configured.sq_poll(SqPoll::On { idle: self.idle }).completions(completions)
    }
}

#[test]
fn an_extension_changes_the_settings_before_the_ring_is_built() -> Test {
    let caller = GkRingBuilder::new().entries(8).full_queue_submits(3);
    let (short, long) = (Duration::from_millis(1), Duration::from_millis(2));
    // The first of two has the last word, and what neither asks for stays.
    let ring = Scheduler::build(&caller, (Polled { idle: short }, Polled { idle: long }))?;
    let expected = caller.clone().sq_poll(SqPoll::On { idle: short }).completions(4096);
    assert_eq!(ring.settings(), &expected);
    // The kernel was asked for the same.
    let inboxes: Vec<_> = (0..4096).map(|_| ring.open_inbox(Log::new(()))).collect::<Result<_, _>>()?;
    assert_eq!(kind(ring.open_inbox(Log::new(()))), Some(io::ErrorKind::OutOfMemory));
    inboxes.into_iter().for_each(|inbox| ring.close_inbox(inbox));
    assert_eq!(block_on(&ring, ring.start(Nop))?, 0);
    // Chosen at run time, and left alone by one that needs nothing.
    let dynamic: Rc<dyn Extension> = Rc::new(Polled { idle: short });
    assert_eq!(Scheduler::build(&caller, dynamic)?.settings(), &expected);
    assert_eq!(Scheduler::build(&caller, Steps::default())?.settings(), &caller);
    // What the kernel does not take makes the build fail.
    struct Wrong;
    impl Extension for Wrong {
        fn settings(&self, configured: GkRingBuilder) -> GkRingBuilder {
            configured.completions(1)
        }
    }
    assert_eq!(errno(Scheduler::build(&caller, Wrong)), Some(libc::EINVAL));
    Ok(())
}

#[test]
fn the_advanced_features_work_together() -> Test {
    for idle in [Duration::from_millis(1), Duration::from_secs(1)] {
        let (messages, shared) = by_message();
        let extension = (Polled { idle }, ((Buffers::new(), Registered::new()), messages));
        let ring = Scheduler::build(&GkRingBuilder::new().entries(8), extension)?;
        receive_with(&ring, |all| &all.1.0.0)?;
        read_with(&ring, |all| &all.1.0.1)?;
        wake_from_another_thread(&ring, &shared)?;
    }
    Ok(())
}

/// Writes down when it is called.
#[derive(Default)]
struct Steps {
    steps: RefCell<Vec<&'static str>>,
    busy: Cell<bool>,
    wait: Cell<Wait>,
}

impl Extension for Steps {
    fn attached(&self, _ring: &Handle) -> io::Result<()> {
        self.steps.borrow_mut().push("attached");
        Ok(())
    }

    fn before_enter(&self, _ring: &Handle) {
        self.steps.borrow_mut().push("before_enter");
    }

    fn before_sleep(&self, _ring: &Handle) -> bool {
        self.steps.borrow_mut().push("before_sleep");
        !self.busy.get()
    }

    fn wait(&self, _configured: Wait) -> Wait {
        self.wait.get()
    }

    fn after_wait(&self, _ring: &Handle) {
        self.steps.borrow_mut().push("after_wait");
    }

    fn after_reap(&self, _ring: &Handle, _round: Round) {
        self.steps.borrow_mut().push("after_reap");
    }

    fn wake(&self, waker: Waker, res: i32) {
        self.steps.borrow_mut().push(if res == 0 { "wake" } else { "wake with an error" });
        waker.wake();
    }

    fn shutdown(&self, ring: &Handle) {
        // Still open: the last chance to start something.
        drop(ring.start(Nop));
        self.steps.borrow_mut().push("shutdown");
    }
}

#[test]
fn an_extension_is_called_at_each_step() -> Test {
    let steps = Rc::new(Steps::default());
    let dynamic: Rc<dyn Extension> = steps.clone();
    let ring = Scheduler::build(&GkRingBuilder::new().entries(8), (dynamic, Steps::default()))?;
    let mut nop = ring.start(Nop);
    assert!(poll_once(&mut nop).is_pending());
    ring.park()?;
    assert_eq!(steps.steps.take(), ["attached", "before_sleep", "before_enter", "after_wait", "wake", "after_reap"]);
    assert_eq!(ring.extension().1.steps.take(), ["attached", "before_sleep", "before_enter", "after_wait", "after_reap"]);
    ring.submit()?;
    assert_eq!(steps.steps.take(), ["before_enter", "after_reap"]);
    // The second one has work: nothing is in flight, so a sleep would never end.
    ring.extension().1.busy.set(true);
    ring.park()?;
    assert_eq!(steps.steps.take(), ["before_sleep", "before_enter", "after_reap"]);
    drop(ring);
    assert_eq!(steps.steps.take(), ["shutdown"]);
    Ok(())
}

#[test]
fn an_extension_shapes_the_wait() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(8), Steps::default())?;
    ring.extension().wait.set(Wait { completions: 2, at_most: Duration::from_millis(50) });
    let timed_park = || {
        let start = Instant::now();
        ring.park_timeout(Duration::from_secs(5))?;
        io::Result::Ok(start.elapsed())
    };
    let _one = ring.start(Nop);
    assert!((40..4000).contains(&timed_park()?.as_millis()), "one completion is enough after 50 ms");
    let _two = (ring.start(Nop), ring.start(Nop));
    assert!(timed_park()? < Duration::from_millis(40), "two are enough at once");
    Ok(())
}

/// Starts what ends the sleep when it is asked how to sleep.
#[derive(Default)]
struct StartsInWait(RefCell<Option<Handle>>);

impl Extension for StartsInWait {
    fn attached(&self, ring: &Handle) -> io::Result<()> {
        self.0.replace(Some(ring.clone()));
        Ok(())
    }

    fn wait(&self, _configured: Wait) -> Wait {
        let Some(ring) = self.0.borrow().clone() else { panic!("it was attached") };
        drop(ring.start(Nop));
        Wait::default()
    }
}

#[test]
fn an_extension_may_use_the_ring_when_asked_how_to_wait() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(8), StartsInWait::default())?;
    // Nothing else is in flight.
    ring.park_timeout(Duration::from_secs(5))?;
    Ok(())
}

#[test]
fn a_scheduler_is_small_whatever_its_extension() {
    assert_eq!((size_of::<Scheduler>(), size_of::<Scheduler<Buffers>>()), (48, 48));
    assert_eq!(size_of::<Ring>(), 8);
}
