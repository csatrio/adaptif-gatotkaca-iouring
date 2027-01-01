//! Random work on rings of many settings: starts, polls, drops, cancels and sleeps in any order, also from inside wakers, owners
//! and the hooks of an extension, some of which panic.
//! What has to hold whatever happens is checked against the kernel, not against a model of it:
//! - nobody writes to a buffer after it was freed, and a buffer has only bytes of its own pipe;
//! - no timer ends too early;
//! - everything ends once it can, with tasks that are polled only when they are woken;
//! - in the end every slot, owner, buffer and file is given back.
//!
//! `STORM_SEEDS=5000 cargo test --release --test storm` looks longer, and `STORM_FIRST=<seed>` begins at a seed that failed.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;
#[path = "../../gatotkaca-iouring-core/tests/common/faults.rs"]
mod faults;

use std::{
    cell::{Cell, RefCell},
    io,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
        linux::net::SocketAddrExt,
        unix::net::{SocketAddr, UnixListener, UnixStream},
    },
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    pin::Pin,
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    },
    task::{Context, Poll, Wake, Waker},
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::{
    buf::IoBufMut,
    completion::{Completion, Completions, Ends},
    target::Target,
    work::Wait,
};
use gatotkaca_iouring_core::{
    advanced::{chain, poll_multi, quiet_chain},
    ring::{Close, Handle, Op, Operation, SharedFd, Token, WhileAside},
};
use gatotkaca_iouring_scheduler::timers::{Deadline, Sleep, sleep};
use gatotkaca_iouring_scheduler::{Extension, GkRingBuilder, Round, Scheduler, SqPoll, TaskRun};
use io_uring::{
    opcode,
    squeue::Entry,
    types::{Fd, TimeoutFlags, Timespec},
};

const FREED: u8 = 0xdd;
const ROOM: usize = 16;

/// xorshift: the same storm for the same seed.
struct Dice(Cell<u64>);

impl Dice {
    fn roll(&self, sides: usize) -> usize {
        let mut x = self.0.get();
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0.set(x);
        (x >> 11) as usize % sides
    }
}

/// A buffer whose memory is painted when it is freed, and then kept, to see whether anybody writes to it.
struct Quarantined(&'static [Cell<u8>], Rc<World>);

// SAFETY: the memory is leaked, so it stays where it is.
unsafe impl IoBufMut for Quarantined {
    fn write_ptr(&mut self) -> *mut u8 {
        self.0.as_ptr().cast_mut().cast()
    }

    fn bytes_total(&mut self) -> usize {
        ROOM
    }

    unsafe fn set_init(&mut self, _len: usize) {}
}

impl Drop for Quarantined {
    fn drop(&mut self) {
        self.0.iter().for_each(|byte| byte.set(FREED));
        self.1.freed.borrow_mut().push(self.0);
    }
}

/// Accepts a connection, whose descriptor somebody has to close.
struct Accept(SharedFd);

// SAFETY: it points to nothing, and the value holds the socket.
unsafe impl Operation for Accept {
    type Output = io::Result<OwnedFd>;

    fn entry(&mut self) -> Entry {
        opcode::Accept::new(Fd(self.0.as_raw_fd()), std::ptr::null_mut(), std::ptr::null_mut()).flags(libc::SOCK_CLOEXEC).build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        // SAFETY: the result of an accept is a new descriptor.
        result.map(|fd| unsafe { OwnedFd::from_raw_fd(fd as RawFd) })
    }

    fn discard(self, result: io::Result<u32>, flags: u32) {
        drop(self.complete(result, flags));
    }
}

enum Any {
    Sleep(Pin<Box<Sleep<Handle>>>),
    Accept(Op<Accept>),
    Close(Op<Close>),
    Read(Op<Read<SharedFd, Quarantined>>, u8),
    Hour(Op<Hour>),
    Nop(Op<Nop>),
}

struct Task {
    op: Any,
    flag: Arc<Flag>,
    /// What its waker does besides waking.
    nosy: bool,
}

struct World {
    ring: Handle,
    dice: Dice,
    tasks: RefCell<Vec<Task>>,
    tokens: RefCell<Vec<Token>>,
    pipes: Vec<(SharedFd, std::fs::File)>,
    freed: RefCell<Vec<&'static [Cell<u8>]>>,
    /// Owners that did not hear their last completion yet, and those that were not dropped yet.
    owners: Cell<(isize, isize)>,
    /// How deep the calls from inside wakers and owners are.
    depth: Cell<u32>,
    /// Whether wakers and owners panic at times.
    panics: Cell<bool>,
    listener: UnixListener,
    address: SocketAddr,
}

thread_local! {
    /// For wakers, which cannot hold it: they are `Send`.
    static WORLD: RefCell<Option<Rc<World>>> = const { RefCell::new(None) };
    /// The ring, for those that drive it from inside a completion. Gone before it is dropped.
    static RING: RefCell<Option<Rc<Scheduler<Meddler>>>> = const { RefCell::new(None) };
}

struct Nosy(Arc<Flag>);

impl Wake for Nosy {
    fn wake(self: Arc<Self>) {
        self.0.0.store(true, SeqCst);
        if let Some(world) = WORLD.with_borrow(Clone::clone) {
            world.meddle();
            world.drive();
            world.panic();
        }
    }
}

struct Owner {
    world: Rc<World>,
    ended: Cell<bool>,
}

impl Completions for Owner {
    fn completed(&self, completion: Completion) {
        assert!(!self.ended.get(), "{completion:?} after the last one");
        if completion.last {
            self.ended.set(true);
            let (ended, dropped) = self.world.owners.get();
            self.world.owners.set((ended - 1, dropped));
        }
        self.world.meddle();
        self.world.drive();
        self.world.panic();
    }
}

/// An owner whose entries were not started, for an error or a panic: it never hears of anything, and was dropped.
struct Unheard<'a>(&'a World, bool);

impl Drop for Unheard<'_> {
    fn drop(&mut self) {
        if self.1 {
            let (ended, dropped) = self.0.owners.get();
            self.0.owners.set((ended - 1, dropped));
        }
    }
}

/// Uses the ring wherever the scheduler calls it, except where that is not allowed.
struct Meddler;

impl Meddler {
    fn meddle(&self) {
        if let Some(world) = WORLD.with_borrow(Clone::clone) {
            world.meddle();
            if world.dice.roll(8) == 0 {
                world.panic();
            }
        }
    }
}

impl Extension for Meddler {
    fn before_enter(&self, _ring: &Handle) {
        self.meddle();
    }

    /// Nothing may be started here.
    fn publish(&self) {
        if let Some(world) = WORLD.with_borrow(Clone::clone) {
            world.panic();
        }
    }

    fn before_sleep(&self, _ring: &Handle) -> bool {
        self.meddle();
        true
    }

    fn wait(&self, configured: Wait) -> Wait {
        self.meddle();
        configured
    }

    fn limit(&self, asked: Duration) -> Duration {
        self.meddle();
        asked
    }

    fn after_wait(&self, _ring: &Handle) {
        self.meddle();
    }

    fn after_reap(&self, _ring: &Handle, _round: Round) {
        self.meddle();
    }

    fn again(&self, _ring: &Handle, round: Round) -> bool {
        self.meddle();
        round.completions > 0 && round.repeats < 3
    }

    fn shutdown(&self, _ring: &Handle) {
        self.meddle();
    }

    fn hold_shutdown(&self, _ring: &Handle, waited: Duration) -> bool {
        self.meddle();
        waited < Duration::from_micros(300)
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        let (ended, dropped) = self.world.owners.get();
        self.world.owners.set((ended, dropped - 1));
        self.world.meddle();
    }
}

fn hour() -> Entry {
    static HOUR: Timespec = Timespec::new().sec(3600);
    opcode::Timeout::new(&raw const HOUR).build()
}

/// Goes off again and again until it is cancelled.
fn often() -> Entry {
    static SOON: Timespec = Timespec::new().nsec(100_000);
    opcode::Timeout::new(&raw const SOON).flags(TimeoutFlags::MULTISHOT).build()
}

fn nop() -> Entry {
    opcode::Nop::new().build()
}

impl World {
    /// What a waker or an owner does, at times: anything that a task can.
    fn meddle(self: &Rc<Self>) {
        if self.depth.get() < 2 && self.dice.roll(3) == 0 {
            self.depth.set(self.depth.get() + 1);
            // It can panic, as making room calls the extension, and is as deep as before then too.
            let ended = catch_unwind(AssertUnwindSafe(|| self.step()));
            self.depth.set(self.depth.get() - 1);
            if let Err(panic) = ended {
                resume_unwind(panic);
            }
        }
    }

    /// Drive the ring from inside a completion.
    fn drive(&self) {
        let ring = RING.with_borrow(Clone::clone);
        if let Some(ring) = ring
            && self.depth.get() < 2
            && self.dice.roll(4) == 0
        {
            self.depth.set(self.depth.get() + 1);
            // It can panic, and is as deep as before then too.
            let ended = catch_unwind(AssertUnwindSafe(|| {
                let _ = if self.dice.roll(2) == 0 { ring.submit() } else { ring.park_timeout(Duration::from_micros(50)) };
            }));
            self.depth.set(self.depth.get() - 1);
            if let Err(panic) = ended {
                resume_unwind(panic);
            }
        }
    }

    fn panic(&self) {
        if self.panics.get() && !std::thread::panicking() && self.dice.roll(20) == 0 {
            std::panic::resume_unwind(Box::new(Planned));
        }
    }

    fn step(self: &Rc<Self>) {
        match self.dice.roll(17) {
            15 | 16 => self.leave_one(),
            13 => self.sleep(),
            14 => self.move_one(),
            0..=2 => self.start(),
            3 => self.start_group(),
            4..=6 => self.poll_one(),
            7 | 8 => drop(self.take_task()),
            9 => self.cancel(),
            10 => {
                // The backlog can be full.
                let _ = UnixStream::connect_addr(&self.address);
            }
            _ => self.write(),
        }
    }

    /// Mostly for a moment, and at times for so long that it does not end by itself.
    fn time(&self) -> Duration {
        Duration::from_micros([0, 100, 3_000, 40_000_000_000][self.dice.roll(4)] * self.dice.roll(1000) as u64 / 1000)
    }

    fn sleep(self: &Rc<Self>) {
        let task = Task {
            op: Any::Sleep(Box::pin(sleep(&self.ring, self.time()))),
            flag: Arc::new(Flag(AtomicBool::new(true))),
            nosy: self.dice.roll(2) == 0,
        };
        self.tasks.borrow_mut().push(task);
    }

    /// Move a timer, which can have been polled or not. Who waits for it is not told.
    fn move_one(&self) {
        let end = Deadline::after(self.time());
        // Taken out: to a time that has passed, `reset` wakes within the call, and the waker uses the list.
        let Some(mut task) = self.take_task() else { return };
        if let Any::Sleep(sleep) = &mut task.op {
            sleep.as_mut().reset(end);
        }
        self.tasks.borrow_mut().push(task);
    }

    fn start(self: &Rc<Self>) {
        let op = match self.dice.roll(6) {
            2 => match self.listener.try_clone() {
                Ok(listener) => Any::Accept(self.ring.start(Accept(SharedFd::new(listener)))),
                Err(error) => panic!("{error}"),
            },
            3 => match self.listener.try_clone().map(|listener| SharedFd::new(listener).close(&self.ring)) {
                Ok(Ok(close)) => Any::Close(close),
                other => panic!("{:?}", other.err()),
            },
            0 => Any::Hour(self.ring.start(Hour::new())),
            1 => Any::Nop(self.ring.start(Nop)),
            _ => {
                let pipe = self.dice.roll(self.pipes.len());
                let memory = Box::leak(vec![Cell::new(0); ROOM].into_boxed_slice());
                let buf = Quarantined(memory, self.clone());
                Any::Read(self.ring.start(Read(self.pipes[pipe].0.clone(), buf)), pipe as u8 + 1)
            }
        };
        let task = Task { op, flag: Arc::new(Flag(AtomicBool::new(true))), nosy: self.dice.roll(2) == 0 };
        self.tasks.borrow_mut().push(task);
    }

    fn start_group(self: &Rc<Self>) {
        let (ended, dropped) = self.owners.get();
        self.owners.set((ended + 1, dropped + 1));
        let owner = Rc::new(Owner { world: self.clone(), ended: Cell::new(false) });
        let mut unheard = Unheard(self, true);
        let readable = Target::Fd(self.pipes[0].0.as_raw_fd());
        // SAFETY: the time is static, and the files are open as long as the world.
        let started = unsafe {
            match self.dice.roll(9) {
                0 => self.ring.start_entries(chain([nop(), hour()]), Ends::Each, owner),
                1 => self.ring.start_entries(quiet_chain([nop(), nop(), hour()]), Ends::Once, owner),
                2 => self.ring.start_entries([hour(), nop()], Ends::Each, owner),
                3 => self.ring.start_entries([poll_multi(readable, libc::POLLIN as u32)], Ends::Each, owner),
                4 => self.ring.start_entries(quiet_chain([nop(), nop()]), Ends::Once, owner),
                5 => self.ring.start_entries([often()], Ends::Each, owner),
                6 => self.ring.start_entries([often(), poll_multi(readable, libc::POLLIN as u32), hour()], Ends::Each, owner),
                _ => self.ring.start_entries([hour()], Ends::Each, owner),
            }
        };
        if let Ok(token) = started {
            unheard.1 = false;
            self.tokens.borrow_mut().push(token);
        }
    }

    // OPTION: there may be none.
    fn take_task(&self) -> Option<Task> {
        let mut tasks = self.tasks.borrow_mut();
        if tasks.is_empty() {
            return None;
        }
        let index = self.dice.roll(tasks.len());
        Some(tasks.swap_remove(index))
    }

    fn poll_one(self: &Rc<Self>) {
        if let Some(task) = self.take_task() {
            self.poll(task);
        }
    }

    /// Set an operation aside, or stop it. Its task is to look at it once more, some time.
    fn leave_one(&self) {
        let Some(mut task) = self.take_task() else { return };
        let meanwhile = [WhileAside::GoesOn, WhileAside::MayStop][self.dice.roll(2)];
        let stop = self.dice.roll(4) == 0;
        macro_rules! leave {
            ($op:expr) => {
                if stop { $op.cancel() } else { $op.set_aside(meanwhile) }
            };
        }
        match &mut task.op {
            Any::Sleep(_) => {}
            Any::Accept(op) => leave!(op),
            Any::Close(op) => op.set_aside(meanwhile),
            Any::Read(op, _) => leave!(op),
            Any::Hour(op) => leave!(op),
            Any::Nop(op) => leave!(op),
        }
        task.flag.0.store(true, SeqCst);
        self.tasks.borrow_mut().push(task);
    }

    /// Poll a task that can have been woken or not. It goes back if it waits.
    fn poll(self: &Rc<Self>, mut task: Task) {
        task.flag.0.store(false, SeqCst);
        let waker = if task.nosy { Waker::from(Arc::new(Nosy(task.flag.clone()))) } else { Waker::from(task.flag.clone()) };
        let context = &mut Context::from_waker(&waker);
        let ended = match &mut task.op {
            Any::Accept(op) => Pin::new(op).poll(context).is_ready(),
            Any::Close(op) => match Pin::new(op).poll(context) {
                Poll::Pending => false,
                Poll::Ready(result) => {
                    assert!(result.is_ok(), "{result:?}");
                    true
                }
            },
            Any::Hour(op) => Pin::new(op).poll(context).is_ready(),
            Any::Sleep(sleep) => match Pin::new(&mut *sleep).poll(context) {
                Poll::Pending => false,
                Poll::Ready(result) => {
                    // An error is a closed ring.
                    assert!(result.is_err() || sleep.deadline().is_over(), "too early");
                    true
                }
            },
            Any::Nop(op) => Pin::new(op).poll(context).is_ready(),
            Any::Read(op, pattern) => match Pin::new(op).poll(context) {
                Poll::Pending => false,
                Poll::Ready((result, buf)) => {
                    // An error is a full queue, a closed ring or a cancel.
                    if let Ok(count) = result {
                        assert!(count > 0 && buf.0[..count as usize].iter().all(|byte| byte.get() == *pattern), "bytes of another pipe");
                    }
                    true
                }
            },
        };
        if !ended {
            self.tasks.borrow_mut().push(task);
        }
    }

    fn cancel(&self) {
        let token = {
            let tokens = self.tokens.borrow();
            if tokens.is_empty() {
                return;
            }
            tokens[self.dice.roll(tokens.len())]
        };
        // Refused if the queue is full.
        let _ = self.ring.cancel(token);
    }

    fn write(&self) {
        let pipe = self.dice.roll(self.pipes.len());
        // A full pipe takes nothing.
        let _ = std::io::Write::write(&mut &self.pipes[pipe].1, &vec![pipe as u8 + 1; 1 + self.dice.roll(2 * ROOM)]);
    }

    fn check_the_freed(&self) {
        for memory in self.freed.borrow().iter() {
            // SAFETY: never freed; volatile, as the kernel may have written it.
            let clean = memory.iter().all(|byte| unsafe { byte.as_ptr().read_volatile() } == FREED);
            assert!(clean, "a buffer was written to after it was freed");
        }
    }
}

/// What the panics of a storm carry.
struct Planned;

/// Run `f`, which may end with one of them.
fn planned(f: impl FnOnce()) {
    if let Err(panic) = catch_unwind(AssertUnwindSafe(f))
        && !panic.is::<Planned>()
    {
        resume_unwind(panic);
    }
}

fn settings(dice: &Dice) -> GkRingBuilder {
    let entries = 1 << dice.roll(4);
    let settings = GkRingBuilder::new().entries(entries.max(4)).completions(entries.max(4) << dice.roll(3));
    let settings = settings.full_queue_submits([0, 1, 8][dice.roll(3)]).submit_all(dice.roll(2) == 0);
    let settings = settings.cancel_retry([Duration::from_millis(1), Duration::ZERO, Duration::from_micros(30)][dice.roll(3)]);
    // The edges of what each setting can be, as far as the storm can wait for it.
    let polls = [Duration::from_millis(10), Duration::ZERO, Duration::from_nanos(1), Duration::from_millis(100)];
    let settings = settings.shutdown_poll(polls[dice.roll(4)]).shutdown_wait([Duration::from_secs(2), Duration::MAX][dice.roll(2)]);
    let at_most = [Duration::from_nanos(1), Duration::from_micros(200), Duration::from_millis(2)][dice.roll(3)];
    let settings = if dice.roll(3) == 0 { settings.wait(Wait { completions: dice.roll(5) as u32, at_most }) } else { settings };
    let settings = settings.stop_idle_multishot(dice.roll(4) > 0).register_ring_fd(dice.roll(4) > 0);
    let settings = settings.timer_slot(dice.roll(3) > 0).timer_tick(Duration::from_nanos([1_000_000, 100_000, 7_000, 1, 0][dice.roll(5)]));
    match dice.roll(5) {
        0 => settings.sq_poll(SqPoll::On { idle: Duration::from_millis(1) }),
        1 => settings.task_run(TaskRun::Immediate),
        2 => settings.task_run(TaskRun::Cooperative),
        _ => settings,
    }
}

fn storm(seed: u64) -> Test {
    let dice = Dice(Cell::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1));
    let settings = settings(&dice);
    let ring = Rc::new(Scheduler::build(&settings, Meddler)?);
    let slots = free_slots(&ring);
    RING.set((dice.roll(2) == 0).then(|| ring.clone()));
    faults::plant([0, 0, 2, 5][dice.roll(4)], seed);
    let mut pipes = Vec::new();
    for _ in 0..3 {
        let (reader, writer) = pipe()?;
        // SAFETY: an open pipe, and flags.
        assert_eq!(unsafe { libc::fcntl(writer.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) }, 0);
        pipes.push((SharedFd::new(OwnedFd::from(reader)), std::fs::File::from(OwnedFd::from(writer))));
    }
    let address = SocketAddr::from_abstract_name(format!("gatotkaca-iouring-storm-{}-{seed}", std::process::id()))?;
    let listener = UnixListener::bind_addr(&address)?;
    let world = Rc::new(World {
        ring: (**ring).clone(),
        dice,
        tasks: RefCell::default(),
        tokens: RefCell::default(),
        pipes,
        freed: RefCell::default(),
        owners: Cell::default(),
        depth: Cell::new(0),
        panics: Cell::new(seed.is_multiple_of(2)),
        listener,
        address,
    });
    WORLD.set(Some(world.clone()));
    for _ in 0..200 {
        match world.dice.roll(8) {
            // A full queue is no error here: it is what some of the settings ask for.
            0 => planned(|| drop(ring.submit())),
            1 => planned(|| drop(ring.park_timeout(Duration::from_micros(world.dice.roll(200) as u64)))),
            _ => planned(|| world.step()),
        }
    }
    world.check_the_freed();
    // A panic while the ring is dropped may cost owners and wakes, which are counted from here on.
    world.panics.set(false);
    if world.dice.roll(2) == 0 {
        // From here on the callers only watch.
        world.depth.set(9);
        finish(&ring, &world, slots)?;
    }
    world.depth.set(9);
    RING.set(None);
    let start = Instant::now();
    assert_eq!(Rc::strong_count(&ring), 1);
    drop(ring);
    assert!(start.elapsed() < Duration::from_secs(1), "the shutdown took {:?}", start.elapsed());
    assert_eq!(world.owners.get(), (0, 0), "owners that did not hear the end, or were not let go");
    // With the ring gone every operation has ended. The world and what its tasks hold go with it.
    for task in world.tasks.take() {
        world.poll(task);
    }
    assert_eq!(world.tasks.borrow().len(), 0, "still pending after the ring is gone");
    faults::plant(0, 0);
    WORLD.set(None);
    world.check_the_freed();
    assert_eq!(Rc::strong_count(&world), 1, "somebody still holds the world");
    Ok(())
}

/// Let everything that can end do so, with tasks that are polled only when they are woken, and count what is given back.
fn finish(ring: &Scheduler<Meddler>, world: &Rc<World>, slots: usize) -> Test {
    let soon = Deadline::after(Duration::from_secs(2));
    let endless = |task: &Task| match &task.op {
        Any::Hour(_) | Any::Accept(_) => true,
        Any::Sleep(sleep) => sleep.deadline() > soon,
        _ => false,
    };
    world.tasks.borrow_mut().retain(|task| !endless(task));
    let start = Instant::now();
    loop {
        // One that is refused, as the queue is full and the settings make no room, was not asked for: then nothing has to come.
        // One that was accepted is not asked for again: it has to be enough.
        world.tokens.borrow_mut().retain(|token| ring.cancel(*token).is_err());
        let refused = world.tokens.borrow().len();
        let (woken, wait): (Vec<_>, Vec<_>) = world.tasks.take().into_iter().partition(|task| task.flag.0.load(SeqCst));
        world.tasks.borrow_mut().extend(wait);
        let idle = woken.is_empty();
        woken.into_iter().for_each(|task| world.poll(task));
        if world.tasks.borrow().is_empty() && world.owners.get() == (0, 0) {
            break;
        }
        for (index, (_, writer)) in world.pipes.iter().enumerate() {
            let _ = std::io::Write::write(&mut &*writer, &[index as u8 + 1; ROOM]);
        }
        // Something always comes if all is cancelled and written to above: to sleep for longer than the whole time is to sleep over it.
        let _ = if idle {
            ring.park_timeout(if refused == 0 { Duration::from_secs(4) } else { Duration::from_millis(1) })
        } else {
            ring.submit()
        };
        assert!(
            start.elapsed() < Duration::from_secs(3),
            "{} tasks were never woken, owners {:?}, {:?}",
            world.tasks.borrow().len(),
            world.owners.get(),
            ring.settings()
        );
    }
    // A slot can still be with what was dropped.
    loop {
        let count = free_slots(ring);
        if count == slots {
            return Ok(());
        }
        assert!(start.elapsed() < Duration::from_secs(5), "{count} of {slots} slots came back, {:?}", ring.settings());
        // The kernel can refuse for a moment.
        let _ = ring.park_timeout(Duration::from_millis(1));
    }
}

fn free_slots(ring: &Scheduler<Meddler>) -> usize {
    let open: Vec<_> = std::iter::from_fn(|| ring.open_inbox(Log::new(())).ok()).collect();
    let count = open.len();
    open.into_iter().for_each(|inbox| ring.close_inbox(inbox));
    count
}

fn open_files() -> std::io::Result<usize> {
    Ok(std::fs::read_dir("/proc/self/fd")?.count())
}

#[test]
fn whatever_happens_nothing_is_lost_or_used_after_it_was_freed() -> Test {
    // UNWRAP: does not panic. Without the variable, or with something else in it, the usual number.
    let number = |name, usual| std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(usual);
    let (first, count) = (number("STORM_FIRST", 1), number("STORM_SEEDS", 150));
    let before = open_files()?;
    for seed in first..first + count {
        // Shown only if it fails.
        println!("seed {seed}");
        storm(seed)?;
    }
    println!("{} faults", faults::hits());
    assert_eq!(open_files()?, before, "files that were not closed");
    Ok(())
}
