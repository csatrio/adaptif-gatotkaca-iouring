//! What an extension can do: provided and registered buffers, wakes from other threads, another way to wait (docs/QA.md Q3).
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gk-ring-core/tests/common/mod.rs"]
mod common;

use std::{
    alloc::{Layout, alloc_zeroed, dealloc},
    cell::{Cell, RefCell},
    fs::File,
    io::{self, Write as _},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    rc::Rc,
    sync::{Arc, Mutex, MutexGuard, PoisonError, atomic::Ordering::SeqCst},
    task::{Context, Wake, Waker},
    time::{Duration, Instant},
};

use common::*;
use gk_ring_contracts::{
    builder::GkRingBuilder,
    completion::{Completion, Completions, Ends},
    target::{AsTarget, Target},
    work::Wait,
};
use gk_ring_core::{
    io_uring::{
        cqueue, opcode,
        types::{BufRingEntry, Fd},
    },
    ring::{Handle, Ring},
};
use gk_ring_scheduler::{Extension, Scheduler};
use gk_ring_utils::{GkRingArc, gk_ring_arc, gk_ring_arc_struct};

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
fn multishot_receive_into_provided_buffers() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(8), Buffers::new())?;
    let (mut client, server) = tcp_pair()?;
    let entry = opcode::RecvMulti::new(Fd(server.as_raw_fd()), 7).build();
    let owner = Log::new(server);
    // SAFETY: the owner holds the socket, the extension the buffers; one last completion.
    unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }?;
    // More rounds than there are buffers: they do come back.
    for round in 0..10u8 {
        client.write_all(&[round; 5])?;
        owner.wait(&ring, 1)?;
        let completion = owner.seen.borrow_mut().remove(0);
        assert_eq!(ring.extension().take(completion)?, [round; 5]);
    }
    drop(client);
    owner.wait(&ring, 1)?;
    assert_eq!(owner.seen(), [(0, 0, true)]);
    Ok(())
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
fn registered_files_and_buffers() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(8), Registered(RefCell::new(Box::new([0; 64]))))?;
    let (reader, mut writer) = pipe()?;
    ring.with_submitter(|submitter| submitter.register_files(&[reader.as_raw_fd()]))??;
    writer.write_all(b"fixed")?;
    // An ordinary operation accepts the registered file.
    let (result, buf) = block_on(&ring, ring.start(Read(FixedFile(0), Vec::with_capacity(8))));
    assert_eq!((result?, buf.as_slice()), (5, &b"fixed"[..]));

    writer.write_all(b"buffer")?;
    let memory = ring.extension().0.borrow_mut().as_mut_ptr();
    let entry = opcode::ReadFixed::new(Fd(reader.as_raw_fd()), memory, 64, 0).build();
    let owner = Log::new(reader);
    // SAFETY: the owner holds the file, the extension the buffer; one completion.
    unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }?;
    owner.wait(&ring, 1)?;
    assert_eq!((owner.seen()[0].1, &ring.extension().0.borrow()[..6]), (6, &b"buffer"[..]));
    Ok(())
}

gk_ring_arc_struct! {
    /// What the threads share: the wakers to wake, and the eventfd that ends the sleep.
    struct Mailbox {
        wakers: Mutex<Vec<Waker>>,
        eventfd: File,
    }
}

impl Mailbox {
    /// The list of wakers, locked.
    fn wakers(&self) -> MutexGuard<'_, Vec<Waker>> {
        // UNWRAP: does not panic. A thread that panicked with the lock leaves a list that is still whole, so it is used.
        self.wakers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Hand `waker` to the thread of the ring, and end its sleep.
    fn wake(&self, waker: Waker) -> io::Result<()> {
        self.wakers().push(waker);
        (&self.eventfd).write_all(&1u64.to_ne_bytes())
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
            let armed = unsafe { ring.start_entries([entry], Ends::Each, self.armed.clone()) };
            assert!(armed.is_ok(), "{armed:?}");
        }
        let wakers = std::mem::take(&mut *self.shared.wakers());
        let sleep = wakers.is_empty();
        wakers.into_iter().for_each(Waker::wake);
        sleep
    }
}

#[test]
fn wake_from_another_thread() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(8), Remote::new())?;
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
                    shared.wake(waker)
                })
            });
            std::task::Poll::Pending
        }),
    );
    assert!((50..5000).contains(&start.elapsed().as_millis()));
    join(thread.into_inner().ok_or_else(|| Failure::missing("the thread"))?)??;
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
fn no_extension_costs_no_space() {
    assert_eq!(size_of::<Scheduler>(), size_of::<(Ring, Rc<()>)>());
}
