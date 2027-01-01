//! The smallest executor that can drive a ring.

use std::{
    cell::RefCell,
    io,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::pin,
    sync::{
        Arc, LazyLock,
        atomic::{AtomicBool, Ordering::SeqCst},
        mpsc::{Receiver, Sender, channel},
    },
    task::{Context, Poll, RawWaker, RawWakerVTable, Wake, Waker},
    time::{Duration, Instant},
};

use gatotkaca_iouring_contracts::builder::GkRingBuilder;
use gatotkaca_iouring_scheduler::{Extension, Scheduler};

use super::failure::{Failure, Test};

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

/// A ring whose shutdown gives up at once: what is in flight then stays so.
pub fn gives_up() -> io::Result<Scheduler> {
    Scheduler::build(&GkRingBuilder::new().entries(4).shutdown_wait(Duration::ZERO), ())
}
