//! What the driver of a runtime needs, built as extensions: timers, a bounded drain, counters, writes that finish at the end (docs/QA.md
//! Q37).
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
    future::poll_fn,
    io::{self, Write as _},
    os::fd::AsRawFd,
    rc::Rc,
    task::{Poll, Waker},
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::{
    completion::{Completion, Completions, Ends},
    work::Backlog,
};
use gatotkaca_iouring_core::{advanced::InboxAddress, ring::Handle};
use gatotkaca_iouring_scheduler::{Entered, Extension, GkRingBuilder, Round, Scheduler, TaskRun};
use io_uring::{
    opcode,
    types::{Fd, Timespec},
};

fn millis(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

/// Timers without an operation of the ring: the next one limits the sleep.
#[derive(Default)]
struct Timers {
    waiting: RefCell<BTreeMap<(Instant, u64), Waker>>,
    last: Cell<u64>,
}

impl Timers {
    async fn sleep(&self, time: Duration) {
        self.last.set(self.last.get() + 1);
        let key = (Instant::now() + time, self.last.get());
        poll_fn(|cx| {
            if Instant::now() >= key.0 {
                return Poll::Ready(());
            }
            self.waiting.borrow_mut().insert(key, cx.waker().clone());
            Poll::Pending
        })
        .await;
    }
}

impl Extension for Timers {
    fn limit(&self, asked: Duration) -> Duration {
        self.waiting.borrow().first_key_value().map_or(asked, |((at, _), _)| at.saturating_duration_since(Instant::now()).min(asked))
    }

    fn after_reap(&self, _ring: &Handle, _round: Round) {
        let now = Instant::now();
        let later = self.waiting.borrow_mut().split_off(&(now, u64::MAX));
        self.waiting.replace(later).into_values().for_each(Waker::wake);
    }
}

#[test]
fn timers_end_the_sleep() -> Test {
    // Passed on by a tuple and by `Rc`.
    let timers = Rc::new(Timers::default());
    let dynamic: Rc<dyn Extension> = timers.clone();
    let ring = Scheduler::build(&GkRingBuilder::new().entries(8), ((), dynamic))?;
    let (start, order) = (Instant::now(), RefCell::new(Vec::new()));
    let task = |time| {
        let (timers, order) = (&timers, &order);
        Box::pin(async move {
            timers.sleep(millis(time)).await;
            order.borrow_mut().push(time);
        })
    };
    let (mut long, mut short) = (task(40), task(10));
    // Nothing is in flight, and nothing else limits the sleep.
    block_on(
        &ring,
        poll_fn(|cx| {
            let ended = [&mut long, &mut short].map(|task| if order.borrow().len() < 2 { task.as_mut().poll(cx) } else { Poll::Ready(()) });
            if ended[0].is_ready() || order.borrow().len() == 2 { Poll::Ready(()) } else { Poll::Pending }
        }),
    );
    assert_eq!(order.take(), [10, 40]);
    assert!((40..4000).contains(&start.elapsed().as_millis()));
    Ok(())
}

/// Wants to sleep for ever.
struct Sleepy;

impl Extension for Sleepy {
    fn limit(&self, _asked: Duration) -> Duration {
        Duration::MAX
    }
}

#[test]
fn no_extension_makes_a_sleep_longer_than_the_caller_allows() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(8), Sleepy)?;
    let start = Instant::now();
    ring.park_timeout(millis(10))?;
    assert!((10..4000).contains(&start.elapsed().as_millis()));
    Ok(())
}

/// Goes on while the kernel has more, for at most so many rounds, and stops at one that brings nothing. Notes every round.
struct Drain {
    at_most: u32,
    rounds: RefCell<Vec<Round>>,
}

impl Drain {
    fn new(at_most: u32) -> Rc<Self> {
        Rc::new(Self { at_most, rounds: RefCell::default() })
    }
}

impl Extension for Drain {
    fn after_reap(&self, _ring: &Handle, round: Round) {
        self.rounds.borrow_mut().push(round);
    }

    fn again(&self, ring: &Handle, round: Round) -> bool {
        let Backlog { task_work, overflow, .. } = ring.backlog();
        (task_work || overflow) && round.repeats < self.at_most && (round.repeats == 0 || round.completions > 0)
    }
}

#[test]
fn another_round_fetches_what_the_kernel_has_left() -> Test {
    const POLLS: usize = 100;
    // How many of the polls one `park` brings, and in how many rounds.
    let park = |at_most: u32| {
        let drain = Drain::new(at_most);
        let dynamic: Rc<dyn Extension> = drain.clone();
        let ring = Scheduler::build(&GkRingBuilder::new().entries(128), ((), dynamic))?;
        let (reader, mut writer) = pipe()?;
        let (fd, owner) = (Fd(reader.as_raw_fd()), Log::new(reader));
        for _ in 0..POLLS {
            let poll = opcode::PollAdd::new(fd, libc::POLLIN as u32).build();
            // SAFETY: the owner holds the pipe; one completion.
            unsafe { ring.start_entries([poll], Ends::Each, owner.clone()) }?;
        }
        assert_eq!(ring.backlog(), Backlog { entries: POLLS, ..Backlog::default() });
        ring.submit()?;
        assert_eq!(ring.backlog(), Backlog::default());
        drain.rounds.take();
        writer.write_all(b"x")?;
        assert!(ring.backlog().task_work);
        ring.park()?;
        let (seen, rounds) = (owner.seen().len(), drain.rounds.take());
        assert_eq!(rounds.iter().map(|round| round.completions).sum::<usize>(), seen);
        assert_eq!(ring.backlog().task_work, seen < POLLS);
        assert!(rounds.iter().map(|round| round.repeats).eq(0..rounds.len() as u32), "{rounds:?}");
        assert_eq!(rounds.iter().filter(|round| round.entered == Entered::Wait).count(), 1, "only the first sleeps");
        Test::Ok((seen, rounds.len()))
    };
    let (seen, rounds) = park(0)?;
    assert!(seen < POLLS && rounds == 1, "the kernel does the work of a part at a time: {seen}");
    let (more, rounds) = park(1)?;
    assert!(more > seen && more < POLLS && rounds == 2, "{more} in {rounds}");
    assert_eq!(park(1000)?.0, POLLS);
    Ok(())
}

#[test]
fn another_round_fetches_what_did_not_fit_the_completion_queue() -> Test {
    for (at_most, expected) in [(0, 4), (8, 6)] {
        // Otherwise a message waits as work of the kernel, and not in the queue.
        let settings = GkRingBuilder::new().entries(4).completions(4).task_run(TaskRun::Immediate);
        let ring = Scheduler::build(&settings, Drain::new(at_most))?;
        let owner = Log::new(());
        let address = InboxAddress::new(&ring, ring.open_inbox(owner.clone())?)?;
        (0..6).try_for_each(|number| address.post(number))?;
        assert!(ring.backlog().overflow);
        ring.submit()?;
        assert_eq!(owner.seen().len(), expected);
        owner.wait(&ring, 6)?;
        assert!(owner.seen().iter().map(|&(_, number, _)| number).eq(0..6), "in order");
        assert!(!ring.backlog().overflow);
    }
    Ok(())
}

#[test]
fn a_round_tells_what_it_did() -> Test {
    let drain = Drain::new(0);
    let ring = Scheduler::build(&GkRingBuilder::new().entries(4), drain.clone())?;
    let round = |entered, completions, early_submits| {
        let rounds = drain.rounds.take();
        let seen: Vec<_> = rounds.iter().map(|round| (round.entered, round.completions, round.early_submits)).collect();
        assert_eq!(seen, [(entered, completions, early_submits)]);
    };
    // Ten in a queue of four: it was full twice.
    let nops: Vec<_> = (0..10).map(|_| ring.start(Nop)).collect();
    assert_eq!(ring.backlog().entries, 2);
    ring.submit()?;
    round(Entered::Submit, 10, 2);
    drop(nops);
    ring.submit()?;
    round(Entered::No, 0, 0);
    let _nop = ring.start(Nop);
    ring.park()?;
    round(Entered::Wait, 1, 0);
    // A closed ring has nothing.
    let handle = Handle::clone(&ring);
    let _left = ring.start(Nop);
    drop(ring);
    assert_eq!(handle.backlog(), Backlog::default());
    Ok(())
}

/// Lets what is marked end by itself when the ring goes, for as long as `patience`.
struct Finish {
    marked: Rc<Cell<u32>>,
    patience: Duration,
}

impl Extension for Finish {
    fn hold_shutdown(&self, _ring: &Handle, waited: Duration) -> bool {
        self.marked.get() > 0 && waited < self.patience
    }
}

/// A timer that counts as marked until it ends.
struct Marked {
    marked: Rc<Cell<u32>>,
    time: Timespec,
    res: Cell<i32>,
}

impl Completions for Marked {
    fn completed(&self, completion: Completion) {
        self.res.set(completion.res);
        self.marked.set(self.marked.get() - 1);
    }
}

#[test]
fn what_is_marked_ends_by_itself_before_the_ring_goes() -> Test {
    // With an operation of `time` that is marked and one that is not: what became of both, and how long it took.
    let run = |time: Duration, patience: Duration| {
        let marked = Rc::new(Cell::new(1));
        let dynamic: Rc<dyn Extension> = Rc::new(Finish { marked: marked.clone(), patience });
        let ring = Scheduler::build(&GkRingBuilder::new().entries(8), (dynamic, ()))?;
        let owner = Rc::new(Marked { marked, time: Timespec::from(time), res: Cell::new(0) });
        let timer = opcode::Timeout::new(&raw const owner.time).build();
        // SAFETY: the owner holds the time; one completion.
        unsafe { ring.start_entries([timer], Ends::Each, owner.clone()) }?;
        let mut other = ring.start(Hour::new());
        let start = Instant::now();
        drop(ring);
        let Poll::Ready(other) = poll_once(&mut other) else { panic!("not ended") };
        Test::Ok((owner.res.get(), errno(other), start.elapsed()))
    };
    let cancelled = Some(libc::ECANCELED);
    let (res, other, took) = run(millis(50), Duration::from_secs(10))?;
    assert_eq!((res, other), (-libc::ETIME, cancelled));
    assert!((50..5000).contains(&took.as_millis()), "{took:?}");
    let (res, other, took) = run(Duration::from_secs(3600), millis(30))?;
    assert_eq!((res, other), (-libc::ECANCELED, cancelled), "its patience is over");
    assert!((30..5000).contains(&took.as_millis()), "{took:?}");
    let (res, other, took) = run(Duration::from_secs(3600), Duration::ZERO)?;
    assert_eq!((res, other), (-libc::ECANCELED, cancelled));
    assert!(took < millis(1000), "{took:?}");
    Ok(())
}

/// From now on the kernel refuses each `io_uring_enter` of this thread that hands over entries, with `EAGAIN` as if it had no memory;
/// if `waits_too`, every one. The thread should end with the test.
fn refuse_entries(waits_too: bool) -> io::Result<()> {
    // Where the number of the call and the lower half of its second argument are in `seccomp_data`.
    const NUMBER: u32 = 0;
    const TO_SUBMIT: u32 = if cfg!(target_endian = "little") { 24 } else { 28 };
    let load = |offset| libc::sock_filter { code: (libc::BPF_LD | libc::BPF_W | libc::BPF_ABS) as u16, jt: 0, jf: 0, k: offset };
    // Skip `jt` instructions if it is equal to `k`, else `jf`.
    let equal = |k, jt, jf| libc::sock_filter { code: (libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K) as u16, jt, jf, k };
    let end = |k| libc::sock_filter { code: (libc::BPF_RET | libc::BPF_K) as u16, jt: 0, jf: 0, k };
    let mut filter = [
        load(NUMBER),
        equal(libc::SYS_io_uring_enter as u32, 0, 2),
        load(TO_SUBMIT),
        equal(if waits_too { u32::MAX } else { 0 }, 0, 1),
        end(libc::SECCOMP_RET_ALLOW),
        end(libc::SECCOMP_RET_ERRNO | libc::EAGAIN as u32),
    ];
    // Another call is allowed too.
    filter[1].jf = 2;
    let program = libc::sock_fprog { len: filter.len() as u16, filter: filter.as_mut_ptr() };
    // SAFETY: plain calls; the kernel copies the program, which lives as long as they do.
    let set = unsafe {
        libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) == 0
            && libc::prctl(libc::PR_SET_SECCOMP, libc::SECCOMP_MODE_FILTER, &raw const program) == 0
    };
    if set { Ok(()) } else { Err(io::Error::last_os_error()) }
}

#[test]
fn a_shutdown_that_the_kernel_refuses_entries_sleeps_until_the_completion() -> Test {
    // What became of a marked timer of 50 ms, and how long the shutdown took. On a thread of its own, for the filter.
    let run = |patience: Duration, waits_too: bool| {
        join(std::thread::spawn(move || {
            let marked = Rc::new(Cell::new(1));
            // Any sleep that a completion does not end is far too long.
            let settings = GkRingBuilder::new().entries(8).shutdown_poll(Duration::from_secs(5)).shutdown_wait(Duration::MAX);
            let ring = Scheduler::build(&settings, Finish { marked: marked.clone(), patience })?;
            let owner = Rc::new(Marked { marked, time: Timespec::from(millis(50)), res: Cell::new(0) });
            let timer = opcode::Timeout::new(&raw const owner.time).build();
            // SAFETY: the owner holds the time; one completion.
            let token = unsafe { ring.start_entries([timer], Ends::Each, owner.clone()) }?;
            ring.submit()?;
            // An entry that waits in the queue for good, so that every submit is refused.
            ring.cancel(token)?;
            refuse_entries(waits_too)?;
            assert_eq!(errno(ring.submit()), Some(libc::EAGAIN));
            let start = Instant::now();
            drop(ring);
            Test::Ok((owner.res.get(), start.elapsed()))
        }))?
    };
    // While it cancels, and while the extension holds it.
    for patience in [Duration::ZERO, Duration::MAX] {
        let (res, took) = run(patience, false)?;
        assert_eq!(res, -libc::ETIME, "the cancel never got there");
        assert!((40..2000).contains(&took.as_millis()), "{took:?}");
    }
    // Without a way to wait nothing can come: it gives up instead of spinning for ever, and leaks what is in flight.
    for patience in [Duration::ZERO, Duration::MAX] {
        let (res, took) = run(patience, true)?;
        assert_eq!(res, 0);
        assert!(took < millis(2000), "{took:?}");
    }
    Ok(())
}

#[test]
fn there_is_no_other_round_without_a_reason() -> Test {
    /// Always wants more.
    struct Greedy(Cell<u32>);
    impl Extension for Greedy {
        fn again(&self, _ring: &Handle, round: Round) -> bool {
            self.0.set(self.0.get() + 1);
            assert_eq!(round.repeats, 0);
            true
        }
    }
    let ring = Scheduler::build(&GkRingBuilder::new().entries(8), Greedy(Cell::new(0)))?;
    let _nop = ring.start(Nop);
    // There is no reason to enter the kernel again: this ends although it is never enough.
    ring.submit()?;
    ring.submit()?;
    assert_eq!(ring.extension().0.get(), 2);
    Ok(())
}
