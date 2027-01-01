//! The smallest executor that can drive a ring, and operations for the tests.
#![allow(dead_code, reason = "each test file uses its own part")]

use std::{
    cell::{Cell, RefCell},
    fmt,
    io::{self, PipeReader, PipeWriter},
    net::{TcpListener, TcpStream},
    panic::{AssertUnwindSafe, Location, catch_unwind},
    pin::pin,
    rc::Rc,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicBool, Ordering::SeqCst},
        mpsc::{Receiver, Sender, channel},
    },
    task::{Context, Poll, RawWaker, RawWakerVTable, Wake, Waker},
    thread::JoinHandle,
    time::{Duration, Instant},
};

use gatotkaca_iouring_contracts::{
    buf::{IoBuf, IoBufMut},
    builder::GkRingBuilder,
    completion::{Completion, Completions},
    target::AsTarget,
};
use gatotkaca_iouring_core::{
    ring::{Op, Operation, SharedFd, WhileAside},
    with_target,
};
use gatotkaca_iouring_scheduler::{Extension, Scheduler};
use io_uring::{
    opcode,
    squeue::Entry,
    types::{Fd, Timespec},
};

/// What a test returns, and a step of one that can fail.
pub type Test<T = ()> = Result<T, Failure>;

/// Why a test failed, and on which line: a `?` on any error makes one, and notes where it stands.
pub struct Failure(String);

impl Failure {
    /// For a value that is not there: `option.ok_or_else(|| Failure::missing("a buffer"))?`.
    #[track_caller]
    pub fn missing(what: &str) -> Self {
        Self(format!("{}: {what} is missing", Location::caller()))
    }
}

impl<E: std::error::Error> From<E> for Failure {
    #[track_caller]
    fn from(error: E) -> Self {
        Self(format!("{}: {error:?}", Location::caller()))
    }
}

/// How the test harness shows it.
impl fmt::Debug for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Wait for a thread. A panic in it is a failure here, on the line of the caller.
#[track_caller]
pub fn join<T>(thread: JoinHandle<T>) -> Test<T> {
    let place = Location::caller();
    thread.join().map_err(|_| Failure(format!("{place}: the thread panicked")))
}

#[derive(Default)]
pub struct Flag(pub AtomicBool);

impl Wake for Flag {
    fn wake(self: Arc<Self>) {
        self.0.store(true, SeqCst);
    }
}

/// Run `future` on `ring`: poll it when woken, else park.
///
/// A ring that cannot park ends the test: `future` has no result then.
pub fn block_on<X: Extension, F: Future>(ring: &Scheduler<X>, future: F) -> F::Output {
    let flag = Arc::new(Flag(AtomicBool::new(true)));
    let waker = Waker::from(flag.clone());
    let mut future = pin!(future);
    loop {
        if flag.0.swap(false, SeqCst) {
            if let Poll::Ready(output) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
                return output;
            }
        } else {
            let parked = ring.park();
            assert!(parked.is_ok(), "{parked:?}");
        }
    }
}

/// Run a test on the ring that all tests of its file share, one after the other.
///
/// A ring belongs to one thread, and each test runs on one of its own: so the ring has a thread too, and the tests are sent there.
/// Whoever needs other settings or an extension, or drops the ring, builds one.
pub fn on_ring(test: fn(&Scheduler) -> Test) -> Test {
    static RING: LazyLock<Sender<Job>> = LazyLock::new(|| {
        let (jobs, received) = channel();
        std::thread::spawn(move || serve(received));
        jobs
    });
    let (answer, ended) = channel();
    RING.send((test, answer)).map_err(|_| Failure::missing("the thread of the ring"))?;
    ended.recv()?
}

/// A test, and where its result goes.
type Job = (fn(&Scheduler) -> Test, Sender<Test>);

fn serve(jobs: Receiver<Job>) {
    thread_local! {
        /// Where the last panic was and what it said.
        static PANIC: RefCell<Option<String>> = const { RefCell::new(None) };
    }
    // What this thread prints would be shown with the test that came first: a panic goes to its own test instead.
    let (this, others) = (std::thread::current().id(), std::panic::take_hook());
    std::panic::set_hook(Box::new(
        move |info| {
            if std::thread::current().id() == this { PANIC.set(Some(info.to_string())) } else { others(info) }
        },
    ));
    let mut shared = None;
    for (test, answer) in jobs {
        let result = shared.take().map_or_else(|| Scheduler::new(8), Ok).map_err(Failure::from).and_then(|ring| {
            // Whatever a test that failed left behind goes with its ring.
            match catch_unwind(AssertUnwindSafe(|| test(&ring).and_then(|()| Ok(settle(&ring)?)))) {
                Ok(Ok(())) => shared = Some(ring),
                Ok(failed) => return failed,
                Err(_) => return Err(Failure(PANIC.take().ok_or_else(|| Failure::missing("the panic"))?)),
            }
            Ok(())
        });
        // Nobody listens if the test is gone.
        let _ = answer.send(result);
    }
}

/// Drive `ring` until nothing comes any more, such as the end of what the last test cancelled.
fn settle(ring: &Scheduler) -> io::Result<()> {
    const QUIET: Duration = Duration::from_millis(2);
    for _ in 0..100 {
        let start = Instant::now();
        ring.park_timeout(QUIET)?;
        if start.elapsed() >= QUIET {
            return Ok(());
        }
    }
    Err(io::ErrorKind::TimedOut.into())
}

/// A waker of nobody that calls `code` each time it is cloned: what an executor may do there.
pub fn on_clone(code: fn()) -> Waker {
    fn clone(data: *const ()) -> RawWaker {
        // SAFETY: `on_clone` made it of a function of this type.
        let code: fn() = unsafe { std::mem::transmute(data) };
        code();
        RawWaker::new(data, &TABLE)
    }
    const fn nothing(_: *const ()) {}
    static TABLE: RawWakerVTable = RawWakerVTable::new(clone, nothing, nothing, nothing);
    // SAFETY: the data is a function, which is there for good. Any thread can call it, and nothing is to be freed.
    unsafe { Waker::new(code as *const (), &TABLE) }
}

/// Poll once, with a waker that does nothing.
pub fn poll_once<F: Future + Unpin>(future: &mut F) -> Poll<F::Output> {
    std::pin::Pin::new(future).poll(&mut Context::from_waker(Waker::noop()))
}

pub fn pipe() -> io::Result<(PipeReader, PipeWriter)> {
    io::pipe()
}

/// When an operation hears that its ring closed while the kernel had it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lost {
    /// A task waits for it.
    Awaited,
    /// It was set aside before the ring closed.
    Aside,
    /// It is set aside after the ring closed.
    AsideLater,
}

/// Poll `operation` once, close its ring without a wait for the kernel, and tell whether the task was woken and what a poll says then. The
/// future comes back: it is for the caller to drop it, or not.
pub fn after_the_end<O: Operation>(ring: Scheduler, mut operation: Op<O>, how: Lost) -> (bool, Poll<O::Output>, Op<O>) {
    assert_eq!(ring.settings().shutdown_wait, Duration::ZERO, "the kernel would be waited for");
    let flag = Arc::new(Flag::default());
    let waker = Waker::from(flag.clone());
    assert!(std::pin::Pin::new(&mut operation).poll(&mut Context::from_waker(&waker)).is_pending());
    if how == Lost::Aside {
        operation.set_aside(WhileAside::GoesOn);
    }
    flag.0.store(false, SeqCst);
    drop(ring);
    let woken = flag.0.load(SeqCst);
    if how == Lost::AsideLater {
        operation.set_aside(WhileAside::GoesOn);
    }
    let polled = std::pin::Pin::new(&mut operation).poll(&mut Context::from_waker(&waker));
    (woken, polled, operation)
}

/// A ring whose shutdown gives up at once: what is in flight then stays so.
pub fn gives_up() -> io::Result<Scheduler> {
    Scheduler::build(&GkRingBuilder::new().entries(4).shutdown_wait(Duration::ZERO), ())
}

pub struct Nop;

// SAFETY: no pointers and no file.
unsafe impl Operation for Nop {
    type Output = io::Result<u32>;

    fn entry(&mut self) -> Entry {
        opcode::Nop::new().build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<u32> {
        result
    }
}

/// Runs for an hour unless it is cancelled.
pub struct Hour(Box<Timespec>);

impl Hour {
    pub fn new() -> Self {
        Self(Box::new(Timespec::new().sec(3600)))
    }
}

// SAFETY: the time is on the heap and lives as long as the value.
unsafe impl Operation for Hour {
    type Output = io::Result<u32>;

    fn entry(&mut self) -> Entry {
        opcode::Timeout::new(&*self.0).build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> io::Result<u32> {
        result
    }
}

pub struct Read<F, B>(pub F, pub B);

// SAFETY: the buffer's memory does not move or go away while the value lives, and the value holds the file.
unsafe impl<F: AsTarget, B: IoBufMut> Operation for Read<F, B> {
    type Output = (io::Result<u32>, B);

    fn entry(&mut self) -> Entry {
        let (ptr, len) = (self.1.write_ptr(), self.1.bytes_total() as u32);
        with_target!(self.0.target(), |fd| opcode::Read::new(fd, ptr, len).offset(u64::MAX).build())
    }

    fn complete(mut self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        if let Ok(n) = &result {
            // SAFETY: the kernel wrote `n` bytes.
            unsafe { self.1.set_init(*n as usize) };
        }
        (result, self.1)
    }
}

pub struct Write<B>(pub SharedFd, pub B);

// SAFETY: as for `Read`.
unsafe impl<B: IoBuf> Operation for Write<B> {
    type Output = (io::Result<u32>, B);

    fn entry(&mut self) -> Entry {
        let (ptr, len) = (self.1.read_ptr(), self.1.bytes_init() as u32);
        with_target!(self.0.target(), |fd| opcode::Write::new(fd, ptr, len).offset(u64::MAX).build())
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        (result, self.1)
    }
}

/// A buffer that tells when it is freed.
pub struct Tracked(pub Vec<u8>, pub Rc<Cell<bool>>);

impl Tracked {
    pub fn new(len: usize) -> (Self, Rc<Cell<bool>>) {
        let freed = Rc::new(Cell::new(false));
        (Self(Vec::with_capacity(len), freed.clone()), freed)
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        self.1.set(true);
    }
}

// SAFETY: that of the `Vec`.
unsafe impl IoBufMut for Tracked {
    fn write_ptr(&mut self) -> *mut u8 {
        self.0.write_ptr()
    }

    fn bytes_total(&mut self) -> usize {
        self.0.bytes_total()
    }

    unsafe fn set_init(&mut self, len: usize) {
        // SAFETY: the caller's promise.
        unsafe { self.0.set_init(len) }
    }
}

/// The kind of a failure.
pub fn kind<T>(result: io::Result<T>) -> Option<io::ErrorKind> {
    result.err().map(|error| error.kind())
}

/// The errno of a failure.
pub fn errno<T>(result: io::Result<T>) -> Option<i32> {
    result.err().and_then(|error| error.raw_os_error())
}

/// An owner that writes down what it hears, and keeps `T` alive for the kernel.
pub struct Log<T = ()> {
    pub seen: RefCell<Vec<Completion>>,
    _data: T,
}

impl<T: 'static> Log<T> {
    pub fn new(data: T) -> Rc<Self> {
        Rc::new(Self { seen: RefCell::default(), _data: data })
    }

    /// `(entry, res, last)` of each completion.
    pub fn seen(&self) -> Vec<(u8, i32, bool)> {
        self.seen.borrow().iter().map(|c| (c.entry, c.res, c.last)).collect()
    }

    /// Drive `ring` until `count` completions came.
    pub fn wait<X: Extension>(&self, ring: &Scheduler<X>, count: usize) -> io::Result<()> {
        let start = Instant::now();
        while self.seen.borrow().len() < count {
            assert!(start.elapsed() < Duration::from_secs(10), "only {:?} came", self.seen());
            ring.park_timeout(Duration::from_secs(1))?;
        }
        Ok(())
    }
}

impl<T: 'static> Completions for Log<T> {
    fn completed(&self, completion: Completion) {
        self.seen.borrow_mut().push(completion);
    }
}

pub fn tcp_pair() -> io::Result<(TcpStream, TcpStream)> {
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let client = TcpStream::connect(listener.local_addr()?)?;
    Ok((client, listener.accept()?.0))
}

/// A message to another ring.
pub struct Message {
    pub ring: i32,
    pub user_data: u64,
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
