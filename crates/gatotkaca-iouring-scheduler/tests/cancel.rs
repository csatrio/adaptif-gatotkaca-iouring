//! Cancelling: what was asked to stop does stop, whatever the kernel was doing at that moment.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    cell::{Cell, RefCell},
    io::{self, Write as _},
    os::fd::{AsRawFd, OwnedFd},
    panic::{AssertUnwindSafe, catch_unwind},
    ptr::NonNull,
    rc::Rc,
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::{completion::Ends, target::Target};
use gatotkaca_iouring_core::{
    advanced::{BufRingMemory, BufRingUse, InboxAddress, chain, quiet_chain, recv_multi, register_buf_ring},
    ring::{Handle, Op, Operation, SharedFd, Token},
};
use gatotkaca_iouring_scheduler::{Extension, GkRingBuilder, Scheduler, SqPoll, TaskRun};
use io_uring::{
    opcode,
    squeue::{Entry, Flags},
    types::{BufRingEntry, Fd, TimeoutFlags, Timespec},
};

/// An entry that ends at once.
fn nop() -> Entry {
    opcode::Nop::new().build()
}

/// An entry that ends only if it is cancelled.
fn hour() -> Entry {
    static HOUR: Timespec = Timespec::new().sec(3600);
    opcode::Timeout::new(&raw const HOUR).build()
}

/// An entry that goes off every other millisecond until it is cancelled.
fn often() -> Entry {
    static SOON: Timespec = Timespec::new().nsec(2_000_000);
    opcode::Timeout::new(&raw const SOON).flags(TimeoutFlags::MULTISHOT).build()
}

fn start<const N: usize>(ring: &Handle, entries: [Entry; N], ends: Ends, owner: &Rc<Log>) -> io::Result<Token> {
    // SAFETY: the time is static, and nothing else is pointed to.
    unsafe { ring.start_entries(entries, ends, owner.clone()) }
}

/// Drive `ring` until `log` heard its last completion. False if that takes too long.
fn ends<X: Extension>(ring: &Scheduler<X>, log: &Log) -> io::Result<bool> {
    let start = Instant::now();
    while !log.seen().iter().any(|(_, _, last)| *last) {
        if start.elapsed() > Duration::from_secs(1) {
            return Ok(false);
        }
        ring.park_timeout(Duration::from_millis(50))?;
    }
    Ok(true)
}

/// While one entry of a chain is done and the next not yet begun, the kernel finds nothing to cancel.
#[test]
fn a_chain_is_cancelled_also_between_two_of_its_entries() -> Test {
    on_ring(|ring| {
        for submitted in [false, true] {
            let log = Log::new(());
            let token = start(ring, chain([nop(), hour()]), Ends::Each, &log)?;
            if submitted {
                ring.submit()?;
            }
            ring.cancel(token)?;
            assert!(ends(ring, &log)?, "submitted before: {submitted}, {:?}", log.seen());
        }
        Ok(())
    })
}

/// As it is while some task is always ready.
#[test]
fn a_loop_that_only_submits_cancels_a_chain_too() -> Test {
    on_ring(|ring| {
        let log = Log::new(());
        let token = start(ring, chain([nop(), hour()]), Ends::Each, &log)?;
        ring.cancel(token)?;
        let start = Instant::now();
        while log.seen().len() < 2 && start.elapsed() < Duration::from_secs(1) {
            ring.submit()?;
        }
        assert_eq!(log.seen(), [(0, 0, false), (1, -libc::ECANCELED, true)]);
        Ok(())
    })
}

#[test]
fn a_quiet_and_a_hard_chain_are_cancelled_to_the_end() -> Test {
    on_ring(|ring| {
        let log = Log::new(());
        let token = start(ring, quiet_chain([nop(), nop(), hour()]), Ends::Once, &log)?;
        ring.cancel(token)?;
        assert!(ends(ring, &log)?, "quiet: {:?}", log.seen());
        // With a hard link the next entry begins also after one that was cancelled.
        let hard = |entry: Entry| entry.flags(Flags::IO_HARDLINK);
        let log = Log::new(());
        let token = start(ring, [hard(hour()), hard(hour()), hour()], Ends::Each, &log)?;
        ring.submit()?;
        ring.cancel(token)?;
        assert!(ends(ring, &log)?, "hard: {:?}", log.seen());
        Ok(())
    })
}

#[test]
fn a_shutdown_cancels_a_chain_between_two_of_its_entries() -> Test {
    let ring = Scheduler::new(8)?;
    let log = Log::new(());
    start(&ring, chain([nop(), hour()]), Ends::Each, &log)?;
    let start = Instant::now();
    drop(ring);
    assert!(start.elapsed() < Duration::from_secs(1), "{:?}", start.elapsed());
    assert_eq!(Rc::strong_count(&log), 1, "the owner is let go, not leaked");
    Ok(())
}

/// After it went off, and until the ring is driven, such a timeout is nowhere to be found. It had a result before, and it need not be the last of
/// those that were started together.
#[test]
fn a_multishot_timeout_is_cancelled_also_while_it_goes_off() -> Test {
    let goes_off = |ring: &Scheduler, log: &Log| {
        log.wait(ring, 1)?;
        std::thread::sleep(Duration::from_millis(5));
        io::Result::Ok(())
    };
    for task_run in [TaskRun::Deferred, TaskRun::Cooperative, TaskRun::Immediate] {
        let settings = GkRingBuilder::new().entries(8).task_run(task_run);
        let ring = Scheduler::build(&settings, ())?;
        let start_one = |which, log: &Rc<Log>| match which {
            0 => start(&ring, [often()], Ends::Each, log),
            1 => start(&ring, [often(), hour()], Ends::Each, log),
            _ => start(&ring, [hour(), often()], Ends::Each, log),
        };
        for which in 0..3 {
            let log = Log::new(());
            let token = start_one(which, &log)?;
            goes_off(&ring, &log)?;
            ring.cancel(token)?;
            assert!(ends(&ring, &log)?, "{task_run:?}, {which}");
            assert_eq!(Rc::strong_count(&log), 1);
        }
        let log = Log::new(());
        for which in 0..3 {
            start_one(which, &log)?;
        }
        goes_off(&ring, &log)?;
        let start = Instant::now();
        drop(ring);
        assert!(start.elapsed() < Duration::from_secs(1), "{task_run:?}: the shutdown took {:?}", start.elapsed());
        assert_eq!(Rc::strong_count(&log), 1, "the owner is let go, not leaked");
    }
    Ok(())
}

/// A read of a pipe into which nobody writes, whether its buffer was freed, and the other end.
type IdleRead = (Op<Read<SharedFd, Tracked>>, Rc<Cell<bool>>, io::PipeWriter);

fn idle_read(ring: &Handle) -> Test<IdleRead> {
    let (reader, writer) = pipe()?;
    let (buf, freed) = Tracked::new(8);
    Ok((ring.start(Read(SharedFd::new(OwnedFd::from(reader)), buf)), freed, writer))
}

/// Its cancel finds no room: it is not lost for that.
#[test]
fn an_operation_dropped_while_the_queue_is_full_is_cancelled_later() -> Test {
    for sq_poll in [SqPoll::Off, SqPoll::On { idle: Duration::from_millis(1) }] {
        let ring = Scheduler::build(&GkRingBuilder::new().entries(4).full_queue_submits(0).sq_poll(sq_poll), ())?;
        let (read, freed, _writer) = idle_read(&ring)?;
        ring.submit()?;
        let mut started = 0;
        // Until the queue is full, which the thread of the kernel can empty again.
        let nops: Vec<_> = std::iter::from_fn(|| {
            started += 1;
            (started < 9).then(|| ring.start(Nop))
        })
        .collect();
        drop(read);
        let start = Instant::now();
        while !freed.get() && start.elapsed() < Duration::from_secs(1) {
            ring.park_timeout(Duration::from_millis(20))?;
        }
        assert!(freed.get(), "{sq_poll:?}: it still holds its buffer, its file and its slot");
        drop(nops);
    }
    Ok(())
}

/// The pause is for one that was not found again and again, and not for others that come meanwhile.
#[test]
fn each_cancel_that_missed_is_asked_again_at_once_the_first_time() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().cancel_retry(Duration::MAX), ())?;
    for round in 0..3 {
        let log = Log::new(());
        ring.cancel(start(&ring, chain([nop(), hour()]), Ends::Each, &log)?)?;
        assert!(ends(&ring, &log)?, "round {round}, {:?}", log.seen());
    }
    Ok(())
}

/// Without room the kernel was not asked at all.
#[test]
fn a_cancel_that_found_no_room_does_not_count_as_asked() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(4).full_queue_submits(0).cancel_retry(Duration::MAX), ())?;
    for _ in 0..2 {
        let (read, freed, _writer) = idle_read(&ring)?;
        ring.submit()?;
        // Nothing that ends, and so nothing that wakes the ring.
        let hours: Vec<_> = (0..4).map(|_| ring.start(Hour::new())).collect();
        drop(read);
        let start = Instant::now();
        while !freed.get() {
            ring.park_timeout(Duration::from_secs(2))?;
            assert!(start.elapsed() < Duration::from_secs(1), "it slept with a cancel that the kernel was not asked for");
        }
        drop(hours);
        ring.submit()?;
    }
    Ok(())
}

/// One that is not found for long, and another that ended before it was asked for.
#[test]
fn a_cancel_that_misses_for_long_limits_each_sleep() -> Test {
    let retry = Duration::from_millis(100);
    let settings = GkRingBuilder::new().entries(4).full_queue_submits(0).cancel_retry(retry).shutdown_wait(Duration::ZERO);
    let ring = Scheduler::build(&settings, ())?;
    let (read, freed, mut writer) = idle_read(&ring)?;
    // Not true: it says nothing at its end, so that the ring takes it for one in flight for good. It has no memory that this would harm.
    let endless = start(&ring, [nop().flags(Flags::SKIP_SUCCESS)], Ends::Each, &Log::new(()))?;
    ring.submit()?;
    ring.cancel(endless)?;
    // It is told, asked for at once, and told again.
    for _ in 0..3 {
        ring.park_timeout(Duration::from_millis(5))?;
    }
    let _hours: Vec<_> = (0..4).map(|_| ring.start(Hour::new())).collect();
    drop(read);
    writer.write_all(b"x")?;
    ring.submit()?;
    assert!(freed.get());
    let start = Instant::now();
    ring.park_timeout(Duration::from_secs(2))?;
    assert!(start.elapsed() < 5 * retry, "{:?}", start.elapsed());
    Ok(())
}

/// Panics when it is told to.
struct PanicsAt(Rc<Cell<bool>>);

impl Extension for PanicsAt {
    fn publish(&self) {
        if self.0.take() {
            std::panic::resume_unwind(Box::new(()));
        }
    }
}

#[test]
fn a_cancel_is_not_lost_when_making_room_for_it_panics() -> Test {
    for again in [false, true] {
        let now = Rc::new(Cell::new(false));
        let ring = Scheduler::build(&GkRingBuilder::new().entries(4), PanicsAt(now.clone()))?;
        let reads = [idle_read(&ring)?, idle_read(&ring)?, idle_read(&ring)?];
        ring.submit()?;
        let mut nops: Vec<_> = (0..4).map(|_| ring.start(Nop)).collect();
        let mut freed = Vec::new();
        for (read, was_freed, writer) in reads {
            // The first is to be cancelled at once, and the others too, or only when the scheduler asks for them again.
            now.set(true);
            assert!(catch_unwind(AssertUnwindSafe(|| drop(read))).is_err());
            freed.push((was_freed, writer));
        }
        if again {
            now.set(true);
            assert!(catch_unwind(AssertUnwindSafe(|| ring.submit())).is_err());
            nops.extend((0..4).map(|_| ring.start(Nop)));
        }
        for _ in 0..10 {
            ring.park_timeout(Duration::from_millis(20))?;
        }
        assert!(freed.iter().all(|(freed, _)| freed.get()), "{:?}", freed.iter().map(|(freed, _)| freed.get()).collect::<Vec<_>>());
        drop(nops);
    }
    Ok(())
}

/// Buffers that the kernel picks from, in memory that is never really freed, so that a write to it after `drop` can be seen.
struct Group {
    ring: NonNull<BufRingEntry>,
    buffer: NonNull<u8>,
    dropped: Rc<Cell<bool>>,
}

const GROUP: u16 = 5;

impl Group {
    fn new() -> Self {
        #[repr(C, align(4096))]
        struct Page([u8; 4096]);
        let page = || NonNull::from(Box::leak(Box::new(Page([0; 4096])))).cast();
        Self { ring: page().cast(), buffer: page(), dropped: Rc::default() }
    }
}

impl Extension for Group {
    fn attached(&self, ring: &Handle) -> io::Result<()> {
        // SAFETY: a page for one entry, and another for its buffer, neither of which is ever freed.
        unsafe {
            register_buf_ring(ring, GROUP, 1, BufRingMemory::Own(self.ring), BufRingUse::Whole)?;
            let entry = &mut *self.ring.as_ptr();
            entry.set_addr(self.buffer.as_ptr() as u64);
            entry.set_len(8);
            entry.set_bid(0);
            BufRingEntry::publish_tail(self.ring.as_ptr(), 1);
        }
        Ok(())
    }
}

impl Drop for Group {
    fn drop(&mut self) {
        self.dropped.set(true);
    }
}

/// Reads into a buffer of the group, and is not cancelled.
struct Picks(SharedFd);

// SAFETY: it points to nothing, and the value holds the file.
unsafe impl Operation for Picks {
    type Output = io::Result<u32>;
    const CANCEL_ON_DROP: bool = false;

    fn entry(&mut self) -> Entry {
        let entry = opcode::Read::new(Fd(self.0.as_raw_fd()), std::ptr::null_mut(), 8).offset(u64::MAX).buf_group(GROUP);
        entry.build().flags(Flags::BUFFER_SELECT)
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<u32> {
        result
    }
}

/// The extension owns the memory of the group. The kernel still writes there when the shutdown gave up waiting.
#[test]
fn memory_of_an_extension_is_not_freed_while_the_kernel_uses_it() -> Test {
    let group = Group::new();
    let (buffer, dropped) = (group.buffer, group.dropped.clone());
    let settings = GkRingBuilder::new().entries(4).task_run(TaskRun::Immediate).shutdown_wait(Duration::ZERO);
    let ring = Scheduler::build(&settings, group)?;
    // Keeps the ring open in the kernel, as it does in a thread that sends messages.
    let address = InboxAddress::new(&ring, ring.open_inbox(Log::new(()))?)?;
    let (reader, mut writer) = pipe()?;
    let read = ring.start(Picks(SharedFd::new(OwnedFd::from(reader))));
    ring.submit()?;
    drop(ring);
    let was_dropped = dropped.get();
    io::Write::write_all(&mut writer, b"late")?;
    // SAFETY: the page is never freed.
    let written = unsafe { buffer.cast::<[u8; 4]>().read_volatile() };
    assert_eq!((&written, was_dropped), (b"late", false), "the kernel wrote into memory of a dropped extension");
    drop((read, address));
    Ok(())
}

struct PanicsAtTheEnd;

impl Extension for PanicsAtTheEnd {
    fn shutdown(&self, _ring: &Handle) {
        panic!("on purpose");
    }
}

/// A panic skips the shutdown, so that the kernel still works on the read.
#[test]
fn memory_of_an_extension_is_not_freed_after_a_panic_in_the_shutdown() -> Test {
    for in_flight in [true, false] {
        let group = Group::new();
        let dropped = group.dropped.clone();
        let ring = Scheduler::build(&GkRingBuilder::new().entries(4), (PanicsAtTheEnd, group))?;
        let read = if in_flight { vec![idle_read(&ring)?] } else { vec![] };
        ring.submit()?;
        assert!(catch_unwind(AssertUnwindSafe(|| drop(ring))).is_err());
        assert_eq!(dropped.get(), !in_flight);
        drop(read);
    }
    Ok(())
}

#[test]
fn an_extension_is_dropped_when_the_kernel_is_done() -> Test {
    let group = Group::new();
    let dropped = group.dropped.clone();
    let ring = Scheduler::build(&GkRingBuilder::new().entries(4), group)?;
    let (read, _freed, _writer) = idle_read(&ring)?;
    ring.submit()?;
    drop(ring);
    assert!(dropped.get());
    drop(read);
    Ok(())
}

thread_local! {
    /// An operation that is done, which a hook drops.
    static DONE: RefCell<Option<Op<Nop>>> = const { RefCell::new(None) };
}

/// Which hook of `park` gives a slot back.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Hook {
    BeforeSleep,
    BeforeEnter,
    Wait,
    Limit,
}

struct GivesBack(Hook, Cell<bool>);

impl GivesBack {
    fn at(&self, hook: Hook) {
        if self.1.get() && self.0 == hook {
            DONE.take();
        }
    }
}

impl Extension for GivesBack {
    fn before_sleep(&self, _ring: &Handle) -> bool {
        self.at(Hook::BeforeSleep);
        true
    }

    fn before_enter(&self, _ring: &Handle) {
        self.at(Hook::BeforeEnter);
    }

    fn wait(&self, configured: gatotkaca_iouring_contracts::work::Wait) -> gatotkaca_iouring_contracts::work::Wait {
        self.at(Hook::Wait);
        configured
    }

    fn limit(&self, asked: Duration) -> Duration {
        self.at(Hook::Limit);
        asked
    }
}

/// Park must not sleep over a task that waits for a slot if there is one.
#[test]
fn a_slot_that_a_hook_gives_back_wakes_who_waits_for_it() -> Test {
    for hook in [Hook::BeforeSleep, Hook::BeforeEnter, Hook::Wait, Hook::Limit] {
        let settings = GkRingBuilder::new().entries(1).completions(1);
        let ring = Scheduler::build(&settings, GivesBack(hook, Cell::new(false)))?;
        DONE.set(Some(ring.start(Nop)));
        ring.submit()?;
        let flag = std::sync::Arc::new(Flag::default());
        let waker = std::task::Waker::from(flag.clone());
        let mut waits = ring.start(Nop);
        assert!(std::pin::Pin::new(&mut waits).poll(&mut std::task::Context::from_waker(&waker)).is_pending());
        ring.extension().1.set(true);
        let start = Instant::now();
        ring.park_timeout(Duration::from_secs(1))?;
        let woken = flag.0.load(std::sync::atomic::Ordering::SeqCst);
        assert!(woken && start.elapsed() < Duration::from_millis(900), "{hook:?}: woken {woken}, after {:?}", start.elapsed());
    }
    Ok(())
}

/// The group with a ring of many entries, all of them the same buffer: nobody looks at it.
struct Many(Group, Cell<u16>);

impl Many {
    /// Hand `count` more over.
    fn free(&self, count: u16) {
        self.1.set(self.1.get().wrapping_add(count));
        // SAFETY: the page of the ring, whose entries were all filled in.
        unsafe { BufRingEntry::publish_tail(self.0.ring.as_ptr(), self.1.get()) };
    }
}

impl Extension for Many {
    fn attached(&self, ring: &Handle) -> io::Result<()> {
        // SAFETY: a page for 256 entries, and another for the buffer, neither of which is ever freed.
        unsafe { register_buf_ring(ring, GROUP, 256, BufRingMemory::Own(self.0.ring), BufRingUse::Whole)? };
        for index in 0..256 {
            // SAFETY: within the page.
            let entry = unsafe { &mut *self.0.ring.as_ptr().add(index) };
            entry.set_addr(self.0.buffer.as_ptr() as u64);
            entry.set_len(8);
            entry.set_bid(index as u16);
        }
        self.free(256);
        Ok(())
    }
}

/// A multishot receive that finds much at once gives way to others in between, and is nowhere to be found for that moment.
#[test]
fn a_multishot_receive_is_cancelled_also_while_it_has_much_to_do() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(8).completions(1024), Many(Group::new(), Cell::new(0)))?;
    let mut survived = Vec::new();
    for pieces in (0..200).step_by(10) {
        let (here, mut there) = std::os::unix::net::UnixStream::pair()?;
        io::Write::write_all(&mut there, &vec![1; 8 * pieces])?;
        let log = Log::new(());
        // SAFETY: it points to nothing, and the socket is open until it ended or the test failed.
        let token = unsafe { ring.start_entries([recv_multi(Target::Fd(here.as_raw_fd()), GROUP, 0)], Ends::Each, log.clone()) }?;
        ring.submit()?;
        ring.cancel(token)?;
        if !ends(&ring, &log)? {
            survived.push((pieces, log.seen().len()));
            // It ends with the stream.
            drop(there);
            assert!(ends(&ring, &log)?);
        }
        ring.extension().free(log.seen().iter().filter(|(_, res, _)| *res > 0).count() as u16);
    }
    assert_eq!(survived, [], "(pieces there were, completions)");
    Ok(())
}

/// An owner that notes its last completion, and how often it was told that the ring is closed.
#[derive(Default)]
struct Told {
    ended: Cell<bool>,
    closed: Cell<usize>,
}

impl gatotkaca_iouring_contracts::completion::Completions for Told {
    fn completed(&self, completion: gatotkaca_iouring_contracts::completion::Completion) {
        self.ended.set(self.ended.get() || completion.last);
    }

    fn closed(&self) {
        self.closed.set(self.closed.get() + 1);
    }
}

/// A shutdown that does not wait for the kernel leaves operations and entries in flight. Nothing completes them any more: the task that waits
/// is woken, and each owner told, once. An operation has no result then, and whoever polls it can ask whether the ring is closed. After a
/// shutdown that waited, the completions told it all, and only an inbox hears of the end.
#[test]
fn a_shutdown_that_gives_up_wakes_who_waits_and_tells_the_owners() -> Test {
    use std::{
        pin::Pin,
        sync::{Arc, atomic::Ordering::SeqCst},
        task::{Context, Waker},
    };
    for gives_up in [true, false] {
        let wait = if gives_up { Duration::ZERO } else { Duration::from_secs(2) };
        let ring = Scheduler::build(&GkRingBuilder::new().entries(8).shutdown_wait(wait), ())?;
        let (mut read, _freed, _writer) = idle_read(&ring)?;
        let flag = Arc::new(Flag::default());
        let waker = Waker::from(flag.clone());
        assert!(Pin::new(&mut read).poll(&mut Context::from_waker(&waker)).is_pending());
        let (owner, inbox) = (Rc::new(Told::default()), Rc::new(Told::default()));
        // SAFETY: the time is static, and nothing else is pointed to.
        unsafe { ring.start_entries([hour()], Ends::Each, owner.clone()) }?;
        ring.open_inbox(inbox.clone())?;
        ring.submit()?;
        flag.0.store(false, SeqCst);
        let handle: Handle = (*ring).clone();
        // The completions of what it cancels are posted only when the kernel is entered to wait, which a shutdown without time does not do.
        drop(ring);
        assert!(flag.0.load(SeqCst) && handle.is_closed(), "gives up: {gives_up}");
        let polled = Pin::new(&mut read).poll(&mut Context::from_waker(&waker));
        assert_eq!(polled.is_pending(), gives_up, "an operation that was in flight has no result");
        assert_eq!((owner.ended.get(), owner.closed.get()), (!gives_up, usize::from(gives_up)), "gives up: {gives_up}");
        assert_eq!((inbox.closed.get(), Rc::strong_count(&inbox)), (1, 1), "an inbox is told, and let go");
        // The owner of entries in flight is kept for the kernel.
        assert_eq!(Rc::strong_count(&owner), if gives_up { 2 } else { 1 });
        if gives_up {
            // The kernel may still write to the buffer: it stays where it is.
            std::mem::forget(read);
        }
    }
    Ok(())
}
