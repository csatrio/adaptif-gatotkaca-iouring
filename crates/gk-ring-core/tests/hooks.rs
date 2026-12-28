//! Each advanced feature in small, through the public interface only: the hooks are wide enough for the crates to come
//! (docs/QA.md Q3).
#![cfg(not(miri))] // io_uring is a system call miri does not know.

mod common;

use std::{
    alloc::{Layout, alloc_zeroed, dealloc},
    cell::{Cell, RefCell},
    fs::File,
    io::{self, Read as _, Write as _},
    net::{TcpListener, TcpStream},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    rc::Rc,
    sync::{Arc, Mutex, atomic::Ordering::SeqCst},
    task::{Context, Wake, Waker},
    time::{Duration, Instant},
};

use common::*;
use gk_ring_core::{
    io_uring::{
        cqueue, opcode,
        squeue::{Entry, Flags},
        types::{BufRingEntry, Fd, Timespec},
    },
    ring::{AsTarget, Completion, Completions, Ends, Extension, Handle, Operation, Ring, SharedFd, Target, Wait},
};
use gk_ring_utils::{GkRingArc, gk_ring_arc, gk_ring_arc_struct};

/// An owner that writes down what it hears, and keeps `T` alive for the kernel.
struct Log<T = ()> {
    seen: RefCell<Vec<Completion>>,
    _data: T,
}

impl<T: 'static> Log<T> {
    fn new(data: T) -> Rc<Self> {
        Rc::new(Self { seen: RefCell::default(), _data: data })
    }

    /// `(entry, res, last)` of each completion.
    fn seen(&self) -> Vec<(u8, i32, bool)> {
        self.seen.borrow().iter().map(|c| (c.entry, c.res, c.last)).collect()
    }

    /// Drive `ring` until `count` completions came.
    fn wait<X: Extension>(&self, ring: &Ring<X>, count: usize) {
        let start = Instant::now();
        while self.seen.borrow().len() < count {
            assert!(start.elapsed() < Duration::from_secs(10), "only {:?} came", self.seen());
            ring.park_timeout(Duration::from_secs(1)).unwrap();
        }
    }
}

impl<T: 'static> Completions for Log<T> {
    fn completed(&self, completion: Completion) {
        self.seen.borrow_mut().push(completion);
    }
}

fn tcp_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    (client, listener.accept().unwrap().0)
}

#[test]
fn multishot_accept() {
    let ring = Ring::new(8).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let entry = opcode::AcceptMulti::new(Fd(listener.as_raw_fd())).build();
    let owner = Log::new(listener);
    // SAFETY: the owner holds the listener; a multishot operation has one last completion.
    let token = unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }.unwrap();
    let clients: Vec<_> = (0..3).map(|_| TcpStream::connect(address).unwrap()).collect();
    owner.wait(&ring, 3);
    for (completion, mut client) in owner.seen.take().into_iter().zip(clients) {
        assert!(completion.more() && !completion.last);
        // SAFETY: the kernel just handed this descriptor out.
        let mut server = File::from(unsafe { OwnedFd::from_raw_fd(completion.res) });
        server.write_all(b"!").unwrap();
        client.read_exact(&mut [0]).unwrap();
    }
    ring.cancel(token).unwrap();
    owner.wait(&ring, 1);
    assert_eq!(owner.seen(), [(0, -libc::ECANCELED, true)]);
    assert_eq!(Rc::strong_count(&owner), 1, "the ring let go");
    ring.cancel(token).unwrap(); // names nothing any more
    ring.submit().unwrap();
}

/// A provided buffer ring: four buffers of 16 bytes. Buffers given back are published in one go, before the next enter.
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

    fn take(&self, completion: Completion) -> Vec<u8> {
        let id = cqueue::buffer_select(completion.flags).expect("a buffer was used");
        // SAFETY: the kernel is done with this buffer until it is given back.
        let bytes = unsafe { std::ptr::read_volatile(&self.data[usize::from(id)]) }[..completion.res as usize].to_vec();
        self.give_back(id);
        bytes
    }
}

impl Extension for Buffers {
    fn attached(&self, ring: &Handle) -> io::Result<()> {
        (0..Self::COUNT).for_each(|id| self.give_back(id));
        // SAFETY: the ring drops this extension, and with it the memory, after it is closed.
        ring.with_submitter(|submitter| unsafe { submitter.register_buf_ring_with_flags(self.memory as u64, Self::COUNT, 7, 0) })?
    }

    fn before_enter(&self, _ring: &Handle) {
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
fn multishot_receive_into_provided_buffers() {
    let ring = Ring::builder().entries(8).build_with(Buffers::new()).unwrap();
    let (mut client, server) = tcp_pair();
    let entry = opcode::RecvMulti::new(Fd(server.as_raw_fd()), 7).build();
    let owner = Log::new(server);
    // SAFETY: the owner holds the socket, the extension the buffers; one last completion.
    unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }.unwrap();
    // More rounds than there are buffers: they do come back.
    for round in 0..10u8 {
        client.write_all(&[round; 5]).unwrap();
        owner.wait(&ring, 1);
        let completion = owner.seen.borrow_mut().remove(0);
        assert_eq!(ring.extension().take(completion), [round; 5]);
    }
    drop(client);
    owner.wait(&ring, 1);
    assert_eq!(owner.seen(), [(0, 0, true)]);
}

#[test]
fn zero_copy_send_in_two_steps() {
    let ring = Ring::new(8).unwrap();
    let (mut client, server) = tcp_pair();
    let data = vec![9u8; 4096].into_boxed_slice();
    let entry = opcode::SendZc::new(Fd(server.as_raw_fd()), data.as_ptr(), data.len() as u32).build();
    let owner = Log::new((server, data));
    // SAFETY: the owner holds the socket and the bytes; the notification is the last completion.
    unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }.unwrap();
    owner.wait(&ring, 1);
    assert_eq!(owner.seen()[0], (0, 4096, false));
    client.read_exact(&mut [0; 4096]).unwrap();
    owner.wait(&ring, 2);
    let notification = owner.seen.borrow()[1];
    assert!(notification.last && cqueue::notif(notification.flags));
}

/// The same as an ordinary operation, which ends when the buffer is free again.
struct SendZc(SharedFd, Box<[u8]>);

// SAFETY: the bytes are on the heap, and the value holds the socket.
unsafe impl Operation for SendZc {
    type Output = (io::Result<u32>, Box<[u8]>);

    fn entry(&mut self) -> Entry {
        opcode::SendZc::new(Fd(self.0.as_raw_fd()), self.1.as_ptr(), self.1.len() as u32).build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        (result, self.1)
    }
}

#[test]
fn p8_zero_copy_send_as_an_operation_returns_the_first_result() {
    let ring = Ring::new(8).unwrap();
    let (mut client, server) = tcp_pair();
    let op = ring.start(SendZc(SharedFd::new(server), vec![3; 100].into_boxed_slice()));
    // The notification comes once the peer has the data.
    let reader = std::thread::spawn(move || client.read_exact(&mut [0; 100]));
    let (result, data) = block_on(&ring, op);
    assert_eq!((result.unwrap(), data.len()), (100, 100));
    reader.join().unwrap().unwrap();
}

#[test]
fn link_timeout() {
    let ring = Ring::new(8).unwrap();
    let (reader, writer) = pipe();
    let (mut buf, time) = (Box::new([0u8; 4]), Box::new(Timespec::new().nsec(20_000_000)));
    let read = opcode::Read::new(Fd(reader.as_raw_fd()), buf.as_mut_ptr(), 4).build().flags(Flags::IO_LINK);
    let timeout = opcode::LinkTimeout::new(&*time).build();
    let owner = Log::new((reader, writer, buf, time));
    // SAFETY: the owner holds the file, the buffer and the time; each entry has one completion.
    unsafe { ring.start_entries([read, timeout], Ends::Each, owner.clone()) }.unwrap();
    owner.wait(&ring, 2);
    let mut seen = owner.seen();
    assert_eq!((seen[0].2, seen[1].2), (false, true));
    seen.sort();
    assert_eq!((seen[0].1, seen[1].1), (-libc::ECANCELED, -libc::ETIME));
}

#[test]
fn a_quiet_chain_completes_once() {
    let ring = Ring::new(8).unwrap();
    let quiet = Flags::IO_LINK | Flags::SKIP_SUCCESS;
    let nop = || opcode::Nop::new().build();
    let good = Log::new(());
    // SAFETY: no pointers and no files; only the last entry of the chain, or the first that fails, completes.
    unsafe { ring.start_entries([nop().flags(quiet), nop().flags(quiet), nop()], Ends::Once, good.clone()) }.unwrap();
    good.wait(&ring, 1);
    let bad_close = opcode::Close::new(Fd(-1)).build().flags(quiet);
    let bad = Log::new(());
    // SAFETY: as above.
    unsafe { ring.start_entries([nop().flags(quiet), bad_close, nop()], Ends::Once, bad.clone()) }.unwrap();
    bad.wait(&ring, 1);
    ring.park_timeout(Duration::from_millis(20)).unwrap();
    assert_eq!((good.seen(), bad.seen()), (vec![(2, 0, true)], vec![(1, -libc::EBADF, true)]));
}

#[test]
fn p14_completions_come_in_order_and_a_chain_is_never_split() {
    let ring = Ring::new(4).unwrap();
    // The queue holds four: most chains find it partly full. Split over two submits, a chain would lose its link, and
    // what follows the failure would succeed.
    let owners: Vec<_> = (0..50)
        .map(|_| {
            let owner = Log::new(());
            let nop = opcode::Nop::new().build();
            let fails = opcode::Close::new(Fd(-1)).build().flags(Flags::IO_LINK);
            // SAFETY: no pointers and no files; each entry has one completion.
            unsafe { ring.start_entries([fails, nop.clone().flags(Flags::IO_LINK), nop], Ends::Each, owner.clone()) }.unwrap();
            owner
        })
        .collect();
    for owner in owners {
        owner.wait(&ring, 3);
        assert_eq!(owner.seen(), [(0, -libc::EBADF, false), (1, -libc::ECANCELED, false), (2, -libc::ECANCELED, true)]);
    }
}

#[test]
fn entries_that_do_not_fit_are_refused_and_the_owner_is_let_go() {
    let ring = Ring::new(2).unwrap();
    let owner = Log::new(());
    let entries = [(); 5].map(|()| opcode::Nop::new().build());
    // SAFETY: no pointers and no files; each entry has one completion.
    let error = unsafe { ring.start_entries(entries, Ends::Each, owner.clone()) }.unwrap_err();
    assert_eq!((error.kind(), Rc::strong_count(&owner)), (io::ErrorKind::InvalidInput, 1));
}

/// A slot of the registered file table.
struct FixedFile(u32);

// SAFETY: the test keeps the slot filled.
unsafe impl AsTarget for FixedFile {
    fn target(&self) -> Target {
        Target::Fixed(self.0)
    }
}

/// One registered buffer.
struct Registered(RefCell<Box<[u8; 64]>>);

impl Extension for Registered {
    fn attached(&self, ring: &Handle) -> io::Result<()> {
        let iovec = libc::iovec { iov_base: self.0.borrow_mut().as_mut_ptr().cast(), iov_len: 64 };
        // SAFETY: the ring drops this extension, and with it the memory, after it is closed.
        ring.with_submitter(|submitter| unsafe { submitter.register_buffers(&[iovec]) })?
    }
}

#[test]
fn registered_files_and_buffers() {
    let ring = Ring::builder().entries(8).build_with(Registered(RefCell::new(Box::new([0; 64])))).unwrap();
    let (reader, mut writer) = pipe();
    ring.with_submitter(|submitter| submitter.register_files(&[reader.as_raw_fd()])).unwrap().unwrap();
    writer.write_all(b"fixed").unwrap();
    // An ordinary operation accepts the registered file.
    let (result, buf) = block_on(&ring, ring.start(Read(FixedFile(0), Vec::with_capacity(8))));
    assert_eq!((result.unwrap(), buf.as_slice()), (5, &b"fixed"[..]));

    writer.write_all(b"buffer").unwrap();
    let memory = ring.extension().0.borrow_mut().as_mut_ptr();
    let entry = opcode::ReadFixed::new(Fd(reader.as_raw_fd()), memory, 64, 0).build();
    let owner = Log::new(reader);
    // SAFETY: the owner holds the file, the extension the buffer; one completion.
    unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }.unwrap();
    owner.wait(&ring, 1);
    assert_eq!((owner.seen()[0].1, &ring.extension().0.borrow()[..6]), (6, &b"buffer"[..]));
}

gk_ring_arc_struct! {
    /// What the threads share: the wakers to wake, and the eventfd that ends the sleep.
    struct Mailbox {
        wakers: Mutex<Vec<Waker>>,
        eventfd: File,
    }
}

/// Wakes from other threads.
struct Remote {
    shared: GkRingArc<Mailbox>,
    armed: Rc<Armed>,
}

/// The read of the eventfd.
struct Armed {
    on: Cell<bool>,
    count: Box<Cell<u64>>,
    shared: GkRingArc<Mailbox>,
}

impl Completions for Armed {
    fn completed(&self, _completion: Completion) {
        self.on.set(false);
    }
}

impl Remote {
    fn new() -> Self {
        // SAFETY: a new descriptor that nobody else has.
        let eventfd = File::from(unsafe { OwnedFd::from_raw_fd(libc::eventfd(0, libc::EFD_CLOEXEC)) });
        let shared = gk_ring_arc!(Mailbox { wakers: Mutex::default(), eventfd });
        Self { armed: Rc::new(Armed { on: Cell::new(false), count: Box::default(), shared: shared.clone() }), shared }
    }
}

impl Extension for Remote {
    fn before_sleep(&self, ring: &Handle) -> bool {
        if !self.armed.on.replace(true) {
            let entry = opcode::Read::new(Fd(self.armed.shared.eventfd.as_raw_fd()), self.armed.count.as_ptr().cast(), 8).build();
            // SAFETY: the owner holds the eventfd and the number; one completion.
            unsafe { ring.start_entries([entry], Ends::Each, self.armed.clone()) }.unwrap();
        }
        let wakers = std::mem::take(&mut *self.shared.wakers.lock().unwrap());
        let sleep = wakers.is_empty();
        wakers.into_iter().for_each(Waker::wake);
        sleep
    }
}

#[test]
fn wake_from_another_thread() {
    let ring = Ring::builder().entries(8).build_with(Remote::new()).unwrap();
    let shared = ring.extension().shared.clone();
    // The task shares only a flag with the thread, never the ring.
    let done = Arc::new(Flag::default());
    let start = Instant::now();
    let thread = std::cell::OnceCell::new();
    block_on(
        &ring,
        std::future::poll_fn(|cx: &mut Context<'_>| {
            if done.0.load(SeqCst) {
                return std::task::Poll::Ready(());
            }
            let (done, shared, waker) = (done.clone(), shared.clone(), cx.waker().clone());
            thread.get_or_init(|| {
                std::thread::spawn(move || {
                    std::thread::sleep(Duration::from_millis(50));
                    done.wake();
                    shared.wakers.lock().unwrap().push(waker);
                    (&shared.eventfd).write_all(&1u64.to_ne_bytes()).unwrap();
                })
            });
            std::task::Poll::Pending
        }),
    );
    assert!((50..5000).contains(&start.elapsed().as_millis()));
    thread.into_inner().unwrap().join().unwrap();
}

/// A message to another ring.
struct Message {
    ring: i32,
    user_data: u64,
}

// SAFETY: no pointers; the test keeps the other ring open.
unsafe impl Operation for Message {
    type Output = io::Result<u32>;

    fn entry(&mut self) -> Entry {
        opcode::MsgRingData::new(Fd(self.ring), 42, self.user_data, None).build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<u32> {
        result
    }
}

#[test]
fn a_message_from_another_ring() {
    let (here, there) = (Ring::new(8).unwrap(), Ring::new(8).unwrap());
    let owner = Log::new(());
    let inbox = here.open_inbox(owner.clone()).unwrap();
    let message = || there.start(Message { ring: here.as_raw_fd(), user_data: inbox.user_data() });
    block_on(&there, message()).unwrap();
    block_on(&there, message()).unwrap();
    owner.wait(&here, 2);
    assert_eq!(owner.seen(), [(0, 42, false), (0, 42, false)]);
    here.close_inbox(inbox);
    assert_eq!(Rc::strong_count(&owner), 1);
    block_on(&there, message()).unwrap();
    here.park_timeout(Duration::from_millis(20)).unwrap();
    assert_eq!(owner.seen().len(), 2, "a closed inbox hears nothing");
}

#[test]
fn a_message_that_came_before_the_ring_is_dropped_is_delivered() {
    let (here, there) = (Ring::new(8).unwrap(), Ring::new(8).unwrap());
    let owner = Log::new(());
    let inbox = here.open_inbox(owner.clone()).unwrap();
    block_on(&there, there.start(Message { ring: here.as_raw_fd(), user_data: inbox.user_data() })).unwrap();
    drop(here);
    assert_eq!((owner.seen(), Rc::strong_count(&owner)), (vec![(0, 42, false)], 1));
}

#[test]
fn cached_readiness() {
    let ring = Ring::new(8).unwrap();
    let (reader, mut writer) = pipe();
    let entry = opcode::PollAdd::new(Fd(reader.as_raw_fd()), libc::POLLIN as u32).multi(true).build();
    let owner = Log::new(reader);
    // SAFETY: the owner holds the file; one last completion.
    let token = unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }.unwrap();
    for count in 1..=2 {
        writer.write_all(b"x").unwrap();
        owner.wait(&ring, count);
    }
    assert!(owner.seen().iter().all(|&(_, events, last)| events & libc::POLLIN as i32 != 0 && !last));
    ring.cancel(token).unwrap();
    owner.wait(&ring, 3);
    assert!(owner.seen()[2].2);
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

    fn wait(&self) -> Wait {
        self.wait.get()
    }

    fn after_wait(&self, _ring: &Handle) {
        self.steps.borrow_mut().push("after_wait");
    }

    fn after_reap(&self, _ring: &Handle) {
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
fn an_extension_is_called_at_each_step() {
    let steps = Rc::new(Steps::default());
    let dynamic: Rc<dyn Extension> = steps.clone();
    let ring = Ring::builder().entries(8).build_with((dynamic, Steps::default())).unwrap();
    let mut nop = ring.start(Nop);
    assert!(poll_once(&mut nop).is_pending());
    ring.park().unwrap();
    assert_eq!(steps.steps.take(), ["attached", "before_sleep", "before_enter", "after_wait", "wake", "after_reap"]);
    assert_eq!(ring.extension().1.steps.take(), ["attached", "before_sleep", "before_enter", "after_wait", "after_reap"]);
    ring.submit().unwrap();
    assert_eq!(steps.steps.take(), ["before_enter", "after_reap"]);
    // The second one has work: nothing is in flight, so a sleep would never end.
    ring.extension().1.busy.set(true);
    ring.park().unwrap();
    assert_eq!(steps.steps.take(), ["before_sleep", "before_enter", "after_reap"]);
    drop(ring);
    assert_eq!(steps.steps.take(), ["shutdown"]);
}

#[test]
fn an_extension_shapes_the_wait() {
    let ring = Ring::builder().entries(8).build_with(Steps::default()).unwrap();
    ring.extension().wait.set(Wait { completions: 2, at_most: Duration::from_millis(50) });
    let timed_park = || {
        let start = Instant::now();
        ring.park_timeout(Duration::from_secs(5)).unwrap();
        start.elapsed()
    };
    let _one = ring.start(Nop);
    assert!((40..4000).contains(&timed_park().as_millis()), "one completion is enough after 50 ms");
    let _two = (ring.start(Nop), ring.start(Nop));
    assert!(timed_park() < Duration::from_millis(40), "two are enough at once");
}

/// Starts what ends the sleep when it is asked how to sleep.
#[derive(Default)]
struct StartsInWait(RefCell<Option<Handle>>);

impl Extension for StartsInWait {
    fn attached(&self, ring: &Handle) -> io::Result<()> {
        self.0.replace(Some(ring.clone()));
        Ok(())
    }

    fn wait(&self) -> Wait {
        drop(self.0.borrow().as_ref().unwrap().start(Nop));
        Wait::default()
    }
}

#[test]
fn an_extension_may_use_the_ring_when_asked_how_to_wait() {
    let ring = Ring::builder().entries(8).build_with(StartsInWait::default()).unwrap();
    // Nothing else is in flight.
    ring.park_timeout(Duration::from_secs(5)).unwrap();
}

#[test]
fn no_extension_costs_no_space() {
    assert_eq!(size_of::<Ring>(), size_of::<Handle>());
}
