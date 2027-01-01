//! A `TcpListener` or `UnixListener` with one entry for all its connections (`accept_multishot`). That it does what the listener of the standard library does:
//! `as_std.rs`.
//!
//! The setting `ACCEPT_SEEDS` in the environment runs the random test longer, as `AGENTS.md` of this crate says how, and `ACCEPT_FIRST=<seed>`
//! begins at a seed that failed.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;
#[path = "../../gatotkaca-iouring-core/tests/common/faults.rs"]
mod faults;

use std::{
    cell::{Cell, RefCell},
    io::{self, ErrorKind, Read, Write},
    net::{Shutdown, TcpStream as Client},
    os::{
        fd::AsRawFd,
        linux::net::SocketAddrExt,
        unix::net::{SocketAddr as UnixAddress, UnixStream as UnixClient},
    },
    pin::Pin,
    process::Command,
    rc::Rc,
    sync::{
        Arc,
        atomic::{
            AtomicU32,
            Ordering::{Relaxed, SeqCst},
        },
    },
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::socket::SocketOptions;
use gatotkaca_iouring_core::ring::Handle;
use gatotkaca_iouring_scheduler::timers::timeout;
use gatotkaca_iouring_scheduler::{Extension, GkRingBuilder, Round, Scheduler, SqPoll, TaskRun};
use gatotkaca_iouring_streams::net::{TcpListener, TcpStream, UnixListener, UnixStream};

const LONG: Duration = Duration::from_secs(5);

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

fn settings() -> GkRingBuilder {
    GkRingBuilder::new().entries(8).accept_multishot(true)
}

fn listen(settings: &GkRingBuilder) -> Test<(Scheduler, TcpListener)> {
    let ring = Scheduler::build(settings, ())?;
    let listener = TcpListener::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
    Ok((ring, listener))
}

/// A connection that sends `number`.
fn client(listener: &TcpListener, number: u32) -> io::Result<Client> {
    let mut client = Client::connect(listener.local_addr()?)?;
    client.write_all(&number.to_le_bytes())?;
    Ok(client)
}

async fn number(server: &TcpStream) -> io::Result<u32> {
    // All that a client sends: a `Vec` can have more room than that, which is not to be waited for.
    let (result, bytes) = server.read(Vec::with_capacity(4)).await;
    result?;
    Ok(bytes.iter().rev().fold(0, |number, byte| number << 8 | u32::from(*byte)))
}

/// Drive the ring until nothing comes for a moment.
fn settle<X: Extension>(ring: &Scheduler<X>) -> Test {
    for _ in 0..5 {
        ring.park_timeout(ms(3))?;
    }
    Ok(())
}

/// A task that is polled by hand.
struct Task<F> {
    future: Pin<Box<F>>,
    flag: Arc<Flag>,
}

impl<F: Future> Task<F> {
    /// It is polled once, and has to wait.
    fn new(future: F) -> Self {
        let mut this = Self { future: Box::pin(future), flag: Arc::default() };
        assert!(this.poll().is_pending());
        this
    }

    fn poll(&mut self) -> Poll<F::Output> {
        self.flag.0.store(false, SeqCst);
        self.future.as_mut().poll(&mut Context::from_waker(&Waker::from(self.flag.clone())))
    }

    fn is_woken(&self) -> bool {
        self.flag.0.load(SeqCst)
    }
}

/// How many connections the kernel has for a listener that were not accepted yet.
fn waiting_in_the_kernel(listener: &TcpListener) -> Test<u32> {
    // SAFETY: numbers only, for which zero is a value.
    let mut info: libc::tcp_info = unsafe { std::mem::zeroed() };
    let mut len = size_of_val(&info) as u32;
    // SAFETY: an open socket, and memory with its size.
    let got = unsafe { libc::getsockopt(listener.as_raw_fd(), libc::IPPROTO_TCP, libc::TCP_INFO, (&raw mut info).cast(), &raw mut len) };
    assert_eq!(got, 0);
    Ok(info.tcpi_unacked)
}

/// Counts what completed.
#[derive(Default)]
struct Count(Cell<usize>);

impl Extension for Count {
    fn after_reap(&self, _ring: &Handle, round: Round) {
        self.0.set(self.0.get() + round.completions);
    }
}

#[test]
fn one_entry_brings_all_connections_in_order() -> Test {
    for settings in [
        settings(),
        settings().task_run(TaskRun::Immediate),
        settings().task_run(TaskRun::Cooperative),
        settings().sq_poll(SqPoll::On { idle: ms(1) }),
        // The entry ends each time the queue is full.
        settings().entries(4).completions(4),
        settings().accept_ahead(0),
        settings().accept_ahead(3),
    ] {
        let (ring, listener) = listen(&settings)?;
        block_on(&ring, async {
            for round in 0..3 {
                let clients: Vec<_> = (0..20).map(|n| client(&listener, n)).collect::<Result<_, _>>()?;
                for (n, client) in clients.iter().enumerate() {
                    let server = if round == 1 {
                        listener.incoming().next().await.ok_or_else(|| Failure::missing("a connection"))??
                    } else {
                        let (server, peer) = listener.accept().await?;
                        assert_eq!(peer, client.local_addr()?, "{settings:?}");
                        server
                    };
                    assert_eq!(number(&server).await?, n as u32, "{settings:?}");
                }
            }
            Test::Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn it_runs_only_if_it_is_asked_for_and_takes_one_entry() -> Test {
    for multishot in [false, true] {
        let ring = Scheduler::build(&settings().accept_multishot(multishot), Count::default())?;
        let listener = TcpListener::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
        let _clients: Vec<_> = (0..5).map(|n| client(&listener, n)).collect::<Result<_, _>>()?;
        settle(&ring)?;
        assert_eq!((ring.extension().0.get(), waiting_in_the_kernel(&listener)?), (0, 5), "not before the first accept");
        block_on(&ring, listener.accept())?;
        settle(&ring)?;
        let expected = if multishot { (5, 0) } else { (1, 4) };
        assert_eq!((ring.extension().0.get(), waiting_in_the_kernel(&listener)?), expected);
    }
    Ok(())
}

#[test]
fn nothing_is_lost_by_giving_up() -> Test {
    let (ring, listener) = listen(&settings())?;
    // The task goes before anything comes, as it was just woken, and because of the time.
    drop(Task::new(listener.accept()));
    let _first = client(&listener, 1)?;
    settle(&ring)?;
    let woken = {
        let task = Task::new(async {
            listener.accept().await?;
            listener.accept().await
        });
        let second = client(&listener, 2)?;
        settle(&ring)?;
        assert!(task.is_woken());
        second
    };
    block_on(&ring, async {
        assert_eq!(number(&listener.accept().await?.0).await?, 2);
        assert_eq!(kind(timeout(&*ring, ms(5), listener.accept()).await.map(drop)), Some(ErrorKind::TimedOut));
        let _third = client(&listener, 3)?;
        assert_eq!(number(&listener.accept().await?.0).await?, 3);
        Test::Ok(())
    })?;
    drop(woken);
    Ok(())
}

#[test]
fn a_listener_that_is_not_asked_stops() -> Test {
    for ahead in [1, 4] {
        let (ring, listener) = listen(&settings().accept_ahead(ahead))?;
        let mut clients = vec![client(&listener, 0)?];
        block_on(&ring, listener.accept())?;
        // One after the other, so that the kernel does not take them all before it hears that it is to stop.
        for n in 1..20 {
            clients.push(client(&listener, n)?);
            ring.park_timeout(ms(2))?;
        }
        let kept = 19 - waiting_in_the_kernel(&listener)?;
        // With room for one it stops at each, and nobody starts it again.
        assert!((ahead - 1..=ahead + 2).contains(&kept), "{kept} for {ahead}");
        block_on(&ring, async {
            for n in 1..20 {
                assert_eq!(number(&listener.accept().await?.0).await?, n);
            }
            Test::Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn what_nobody_took_is_closed_with_the_listener() -> Test {
    let (ring, listener) = listen(&settings())?;
    let (address, other) = (listener.local_addr()?, listener.try_clone()?);
    let mut clients: Vec<_> = (0..4).map(|n| client(&listener, n)).collect::<Result<_, _>>()?;
    let first = block_on(&ring, listener.accept())?;
    settle(&ring)?;
    drop(listener);
    settle(&ring)?;
    // Still there: the other descriptor has them.
    assert_eq!(block_on(&ring, async { number(&other.accept().await?.0).await })?, 1);
    drop(other);
    settle(&ring)?;
    assert!(Client::connect(address).is_err(), "the port is free");
    for client in &mut clients[2..] {
        client.set_read_timeout(Some(LONG))?;
        assert_ne!(kind(client.read(&mut [0])), Some(ErrorKind::WouldBlock), "the peer hears of it");
    }
    clients[0].set_read_timeout(Some(ms(5)))?;
    assert_eq!(kind(clients[0].read(&mut [0])), Some(ErrorKind::WouldBlock), "this one was taken");
    drop(first);
    Ok(())
}

#[test]
fn each_task_that_waits_gets_one_and_passes_on_what_it_does_not_take() -> Test {
    let (ring, listener) = listen(&settings())?;
    let mut tasks: Vec<_> = (0..4).map(|_| Task::new(listener.accept())).collect();
    let _clients = [client(&listener, 0)?, client(&listener, 1)?];
    settle(&ring)?;
    assert_eq!(tasks.iter().map(Task::is_woken).collect::<Vec<_>>(), [true, true, false, false]);
    // Dropped before it ran.
    drop(tasks.remove(0));
    assert_eq!(tasks.iter().map(Task::is_woken).collect::<Vec<_>>(), [true, true, false]);
    let taken = [tasks.remove(0), tasks.remove(0)].map(|mut task| task.poll().is_ready());
    // The other can have been woken for nothing, and waits on.
    assert_eq!((taken, tasks[0].poll().is_pending()), ([true; 2], true));
    // One that leaves the line, and one that comes with another waker.
    let mut last = Task::new(listener.accept());
    drop(tasks);
    assert!(!last.is_woken(), "there is nothing to do");
    last.flag = Arc::default();
    assert!(last.poll().is_pending());
    let _client = client(&listener, 2)?;
    settle(&ring)?;
    assert!(last.is_woken() && last.poll().is_ready());
    Ok(())
}

#[test]
fn without_a_slot_it_waits_for_one_like_every_accept() -> Test {
    let (ring, listener) = listen(&settings().entries(4).completions(4).timer_slot(false))?;
    let mut hours: Vec<_> = (0..4).map(|_| ring.start(Hour::new())).collect();
    ring.submit()?;
    // Two that wait, each for a slot of its own.
    let mut tasks = [Task::new(listener.accept()), Task::new(listener.accept())];
    let _clients = [client(&listener, 0)?, client(&listener, 1)?];
    settle(&ring)?;
    let early = tasks.each_mut().map(Task::poll);
    assert!(early.iter().all(Poll::is_pending), "{early:?}");
    hours.pop();
    let start = Instant::now();
    let mut left = tasks.len();
    let mut done = [false; 2];
    while left > 0 {
        assert!(start.elapsed() < LONG, "{done:?}");
        ring.park_timeout(ms(20))?;
        for (task, done) in tasks.iter_mut().zip(&mut done) {
            if !*done && task.is_woken() && task.poll().is_ready() {
                (*done, left) = (true, left - 1);
            }
        }
    }
    drop(tasks);
    // With a slot it is one entry again. Another is for the read.
    hours.pop();
    let _more = [client(&listener, 2)?, client(&listener, 3)?];
    block_on(&ring, async {
        assert_eq!(number(&listener.accept().await?.0).await?, 2);
        Test::Ok(())
    })?;
    settle(&ring)?;
    assert_eq!(waiting_in_the_kernel(&listener)?, 0);
    Ok(())
}

#[test]
fn it_does_not_begin_while_others_wait_for_their_own() -> Test {
    let (ring, listener) = listen(&settings().entries(4).completions(4).timer_slot(false))?;
    let mut hours: Vec<_> = (0..4).map(|_| ring.start(Hour::new())).collect();
    let mut first = Task::new(listener.accept());
    hours.truncate(2);
    settle(&ring)?;
    assert!(first.is_woken() && first.poll().is_pending());
    // There is a slot for this one, and it would go on when nobody waits for it.
    drop(Task::new(listener.accept()));
    let _clients: Vec<_> = (0..4).map(|n| client(&listener, n)).collect::<Result<_, _>>()?;
    settle(&ring)?;
    assert!(first.is_woken() && first.poll().is_ready());
    assert!(waiting_in_the_kernel(&listener)? > 0);
    Ok(())
}

/// A name that nobody else has.
fn name() -> io::Result<UnixAddress> {
    static COUNT: AtomicU32 = AtomicU32::new(0);
    UnixAddress::from_abstract_name(format!("gk-accept-{}-{}", std::process::id(), COUNT.fetch_add(1, Relaxed)))
}

fn unix_client(listener: &UnixListener, number: u8) -> io::Result<UnixClient> {
    let mut client = UnixClient::connect_addr(&listener.local_addr()?)?;
    client.write_all(&[number])?;
    Ok(client)
}

async fn unix_number(server: &UnixStream) -> Test<u8> {
    let (result, bytes) = server.read(Vec::with_capacity(1)).await;
    result?;
    bytes.first().copied().ok_or_else(|| Failure::missing("a number"))
}

#[test]
fn a_unix_listener_does_the_same() -> Test {
    for multishot in [false, true] {
        let ring = Scheduler::build(&settings().accept_multishot(multishot), Count::default())?;
        let listener = UnixListener::bind_addr(&ring, &name()?, &SocketOptions::new())?;
        let clients: Vec<_> = (0..6).map(|n| unix_client(&listener, n)).collect::<Result<_, _>>()?;
        block_on(&ring, async {
            assert_eq!(unix_number(&listener.accept().await?.0).await?, 0);
            settle(&ring)?;
            // One more for the read.
            assert_eq!(ring.extension().0.get(), if multishot { 7 } else { 2 });
            if !multishot {
                return Ok(());
            }
            // One that took a connection and is dropped, and one that had none yet.
            drop(Task::new(async {
                listener.accept().await?;
                std::future::pending::<io::Result<()>>().await
            }));
            let next = listener.incoming().next().await.ok_or_else(|| Failure::missing("a connection"))??;
            assert_eq!(unix_number(&next).await?, 2);
            for number in 3..6 {
                assert_eq!(unix_number(&listener.accept().await?.0).await?, number);
            }
            drop(Task::new(listener.accept()));
            let _late = unix_client(&listener, 6)?;
            assert_eq!(unix_number(&listener.accept().await?.0).await?, 6);
            Test::Ok(())
        })?;
        drop(clients);
    }
    Ok(())
}

#[test]
fn a_unix_peer_keeps_its_name_when_it_is_gone() -> Test {
    let ring = Scheduler::build(&settings(), ())?;
    let listener = UnixListener::bind_addr(&ring, &name()?, &SocketOptions::new())?;
    drop(Task::new(listener.accept()));
    // The standard library cannot name a client: so a socket for it.
    let (own, mut raw) = (name()?, unix_client(&listener, 1)?);
    // SAFETY: plain calls on a new socket, with an address of that length.
    let named = unsafe {
        let fd = libc::socket(libc::AF_UNIX, libc::SOCK_STREAM, 0);
        assert!(fd >= 0);
        std::os::fd::FromRawFd::from_raw_fd(fd)
    };
    let named: std::os::fd::OwnedFd = named;
    let bind = |address: &UnixAddress, call: unsafe extern "C" fn(i32, *const libc::sockaddr, u32) -> i32| {
        // UNWRAP: does not panic. All addresses here are abstract, and an empty name would fail the call.
        let text = address.as_abstract_name().unwrap_or_default();
        // SAFETY: integers only.
        let mut to: libc::sockaddr_un = unsafe { std::mem::zeroed() };
        to.sun_family = libc::AF_UNIX as u16;
        for (to, from) in to.sun_path[1..].iter_mut().zip(text) {
            *to = *from as libc::c_char;
        }
        // SAFETY: an open socket and an address of that length.
        unsafe { call(named.as_raw_fd(), (&raw const to).cast(), (3 + text.len()) as u32) }
    };
    assert_eq!((bind(&own, libc::bind), bind(&listener.local_addr()?, libc::connect)), (0, 0));
    drop(named);
    settle(&ring)?;
    raw.write_all(b"x")?;
    block_on(&ring, async {
        assert!(listener.accept().await?.1.is_unnamed());
        let (server, peer) = listener.accept().await?;
        assert_eq!(peer.as_abstract_name(), own.as_abstract_name());
        assert_eq!(server.read(Vec::with_capacity(1)).await.0?, 0);
        Test::Ok(())
    })
}

#[test]
fn a_unix_listener_goes_back_and_closes_what_nobody_took() -> Test {
    let ring = Scheduler::build(&settings(), ())?;
    let listener = UnixListener::bind_addr(&ring, &name()?, &SocketOptions::new())?;
    let mut clients = [unix_client(&listener, 0)?, unix_client(&listener, 1)?, unix_client(&listener, 2)?];
    block_on(&ring, listener.accept())?;
    settle(&ring)?;
    let Err(listener) = listener.into_std() else { panic!("connections wait") };
    settle(&ring)?;
    let other = listener.try_clone()?;
    drop(listener);
    other.set_nonblocking(true)?;
    assert_eq!(block_on(&ring, async { unix_number(&other.accept().await?.0).await })?, 1);
    drop(other);
    settle(&ring)?;
    // Its byte was never read.
    clients[2].set_read_timeout(Some(LONG))?;
    assert_eq!(kind(clients[2].read(&mut [0])), Some(ErrorKind::ConnectionReset));
    Ok(())
}

thread_local! {
    static RING: RefCell<Option<Rc<Scheduler>>> = const { RefCell::new(None) };
}

#[test]
fn a_connection_that_comes_while_the_waker_is_made_is_taken() -> Test {
    let (ring, listener) = listen(&settings())?;
    let ring = Rc::new(ring);
    RING.set(Some(ring.clone()));
    let mut accept = Box::pin(listener.accept());
    assert!(poll_once(&mut accept).is_pending());
    let _client = client(&listener, 0)?;
    // It wakes the waker before, and the new one will not be.
    let waker = on_clone(|| {
        let parked = RING.with_borrow(Clone::clone).map(|ring| ring.park_timeout(ms(20)));
        assert!(matches!(parked, Some(Ok(()))), "{parked:?}");
    });
    assert!(accept.as_mut().poll(&mut Context::from_waker(&waker)).is_ready());
    RING.set(None);
    Ok(())
}

#[test]
fn it_goes_back_to_the_standard_library_without_losing_one() -> Test {
    let (ring, listener) = listen(&settings())?;
    let _clients = [client(&listener, 0)?, client(&listener, 1)?];
    block_on(&ring, listener.accept())?;
    settle(&ring)?;
    let holder = listener.clone();
    let Err(listener) = listener.into_std() else { panic!("another holder has it") };
    drop(holder);
    // The entry runs, and a connection waits.
    let Err(listener) = listener.into_std() else { panic!("a connection waits") };
    settle(&ring)?;
    let _later = client(&listener, 2)?;
    settle(&ring)?;
    let Err(listener) = listener.into_std() else { panic!("a connection waits") };
    listener.set_nonblocking(true)?;
    assert_eq!(block_on(&ring, async { number(&listener.accept().await?.0).await })?, 1);
    let Ok(std) = listener.into_std() else { panic!("there is nothing left") };
    std.set_nonblocking(false)?;
    let mut bytes = [0; 4];
    std.accept()?.0.read_exact(&mut bytes)?;
    assert_eq!(u32::from_le_bytes(bytes), 2, "it was stopped");
    // Nothing waits, but one could come until it has stopped.
    let listener = TcpListener::from_std(&ring, std)?;
    drop(Task::new(listener.accept()));
    let other = listener.try_clone()?;
    let Ok(std) = listener.into_std() else { panic!("the other goes on with it") };
    let Err(other) = other.into_std() else { panic!("it runs") };
    settle(&ring)?;
    assert!(other.into_std().is_ok());
    // One that never accepted has nothing to stop.
    assert!(TcpListener::from_std(&ring, std)?.into_std().is_ok());
    Ok(())
}

#[test]
fn a_connection_that_was_reset_has_no_address_and_is_passed_over() -> Test {
    let (ring, listener) = listen(&settings())?;
    drop(Task::new(listener.accept()));
    let reset = client(&listener, 0)?;
    let ended = client(&listener, 1)?;
    settle(&ring)?;
    let now = libc::linger { l_onoff: 1, l_linger: 0 };
    // SAFETY: an open socket, and a value with its size.
    let set = unsafe {
        libc::setsockopt(reset.as_raw_fd(), libc::SOL_SOCKET, libc::SO_LINGER, (&raw const now).cast(), size_of_val(&now) as u32)
    };
    assert_eq!(set, 0);
    drop(reset);
    ended.shutdown(Shutdown::Write)?;
    block_on(&ring, async {
        // One that only sends no more is a connection like others.
        assert_eq!(number(&listener.accept().await?.0).await?, 1);
        Test::Ok(())
    })
}

/// Then nothing tells of the end of the entry. A call would wait for it for ever.
#[test]
fn after_a_shutdown_that_did_not_wait_an_accept_says_that_the_ring_is_closed() -> Test {
    let (ring, listener) = listen(&settings().shutdown_wait(Duration::ZERO))?;
    let other = TcpListener::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
    drop((Task::new(listener.accept()), Task::new(other.accept())));
    settle(&ring)?;
    drop(ring);
    assert!(other.into_std().is_ok(), "nothing runs that would have to be stopped first");
    for _ in 0..2 {
        let Poll::Ready(result) = poll_once(&mut Box::pin(listener.accept()).as_mut()) else { panic!("it would wait for ever") };
        assert_eq!(kind(result.map(drop)), Some(ErrorKind::NotConnected));
    }
    Ok(())
}

#[test]
fn an_error_goes_to_who_waits_and_the_next_accept_begins_anew() -> Test {
    // A process of its own, as it runs out of files.
    if std::env::var_os("GK_ALONE").is_none() {
        let test = "an_error_goes_to_who_waits_and_the_next_accept_begins_anew";
        let ended = Command::new(std::env::current_exe()?).args(["--exact", test]).env("GK_ALONE", "1").output()?;
        assert!(ended.status.success(), "{}", String::from_utf8_lossy(&ended.stdout));
        return Ok(());
    }
    let files = |most: u64| {
        // SAFETY: a limit of this process, from memory of its size.
        let set = unsafe {
            let mut limit: libc::rlimit = std::mem::zeroed();
            libc::getrlimit(libc::RLIMIT_NOFILE, &raw mut limit);
            limit.rlim_cur = most.min(limit.rlim_max);
            libc::setrlimit(libc::RLIMIT_NOFILE, &raw const limit)
        };
        assert_eq!(set, 0);
    };
    // It stops after each, and the kernel notes the limit as it begins.
    let (ring, listener) = listen(&settings().accept_ahead(1))?;
    // The first time it is a descriptor for the entry that is missing, and then one for the connection.
    for first in [true, false] {
        let _client = client(&listener, 0)?;
        files(3);
        let failed = block_on(&ring, listener.accept()).map(drop);
        files(1024);
        assert_eq!(errno(failed), Some(libc::EMFILE), "first {first}");
        block_on(&ring, async { timeout(&*ring, LONG, listener.accept()).await? })?;
        settle(&ring)?;
    }
    // `take_error` leaves it to who was woken for it. If that one is gone it is for nobody, and the next begins when there are files again.
    for gone in [false, true] {
        let mut waits = Task::new(listener.accept());
        let _client = client(&listener, 0)?;
        files(3);
        settle(&ring)?;
        files(1024);
        assert!(waits.is_woken() && listener.take_error()?.is_none());
        if !gone {
            assert!(matches!(waits.poll(), Poll::Ready(Err(error)) if error.raw_os_error() == Some(libc::EMFILE)));
        }
        drop(waits);
        block_on(&ring, async { timeout(&*ring, LONG, listener.accept()).await? })?;
        settle(&ring)?;
    }
    // There is a file for one of two, and the task is woken for that one: the error is for nobody, and is not kept.
    let _clients = [client(&listener, 0)?, client(&listener, 1)?];
    files(std::fs::File::open("/dev/null")?.as_raw_fd() as u64 + 1);
    let taken = block_on(&ring, listener.accept()).map(drop);
    files(1024);
    taken?;
    settle(&ring)?;
    block_on(&ring, async { timeout(&*ring, LONG, listener.accept()).await? })?;
    Ok(())
}

/// xorshift64*.
#[derive(Clone)]
struct Dice(Rc<Cell<u64>>);

impl Dice {
    fn roll(&self, sides: usize) -> usize {
        let mut x = self.0.get();
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0.set(x);
        (x.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 16) as usize % sides
    }
}

fn open_files() -> io::Result<usize> {
    Ok(std::fs::read_dir("/proc/self/fd")?.count())
}

/// A kind of listener, for the random test.
trait Kind: Clone + 'static {
    type Stream;
    type Client: AsRawFd;

    fn listen(ring: &Handle) -> io::Result<Self>;
    fn again(&self) -> io::Result<Self>;
    fn client(&self, number: u32) -> io::Result<Self::Client>;
    fn take(self) -> impl Future<Output = io::Result<Self::Stream>>;
    /// The number that its client sent, whose address it has to have.
    fn number(stream: &Self::Stream, clients: &[Self::Client]) -> impl Future<Output = Test<u32>>;
}

impl Kind for TcpListener {
    type Stream = (TcpStream, std::net::SocketAddr);
    type Client = Client;

    fn listen(ring: &Handle) -> io::Result<Self> {
        Self::bind(ring, "127.0.0.1:0", &SocketOptions::new())
    }

    fn again(&self) -> io::Result<Self> {
        self.try_clone()
    }

    fn client(&self, number: u32) -> io::Result<Client> {
        client(self, number)
    }

    async fn take(self) -> io::Result<Self::Stream> {
        self.accept().await
    }

    async fn number((server, peer): &Self::Stream, clients: &[Client]) -> Test<u32> {
        let number = number(server).await?;
        assert_eq!((*peer, server.peer_addr()?), (clients[number as usize].local_addr()?, *peer));
        Ok(number)
    }
}

impl Kind for UnixListener {
    type Stream = UnixStream;
    type Client = UnixClient;

    fn listen(ring: &Handle) -> io::Result<Self> {
        Self::bind_addr(ring, &name()?, &SocketOptions::new())
    }

    fn again(&self) -> io::Result<Self> {
        self.try_clone()
    }

    fn client(&self, number: u32) -> io::Result<UnixClient> {
        unix_client(self, number as u8)
    }

    async fn take(self) -> io::Result<UnixStream> {
        let (stream, peer) = self.accept().await?;
        assert!(peer.is_unnamed());
        Ok(stream)
    }

    async fn number(server: &UnixStream, _clients: &[UnixClient]) -> Test<u32> {
        unix_number(server).await.map(u32::from)
    }
}

/// Tasks that accept, give up and come again, with handles of their own, while connections come and the kernel refuses at times. Each connection
/// is taken once.
fn storm<L: Kind>(seed: u64) -> Test {
    const CONNECTIONS: u32 = 40;
    let dice = Dice(Rc::new(Cell::new(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1)));
    let entries = 4 << dice.roll(3);
    let settings = settings()
        .entries(entries)
        .completions(entries << dice.roll(3))
        .accept_ahead([0, 1, 3, 10, 128][dice.roll(5)])
        .full_queue_submits([1, 8][dice.roll(2)])
        .submit_all(dice.roll(2) == 0)
        .cancel_retry([Duration::from_millis(1), Duration::ZERO, Duration::from_micros(30)][dice.roll(3)])
        .shutdown_poll([Duration::from_millis(10), Duration::ZERO, Duration::from_nanos(1)][dice.roll(3)])
        .stop_idle_multishot(dice.roll(4) > 0)
        .timer_slot(dice.roll(2) == 0);
    let settings = match dice.roll(5) {
        0 => settings.sq_poll(SqPoll::On { idle: ms(1) }),
        1 => settings.task_run(TaskRun::Immediate),
        2 => settings.task_run(TaskRun::Cooperative),
        _ => settings,
    };
    let ring: Scheduler = Scheduler::build(&settings, ())?;
    let listener = L::listen(&ring)?;
    // Without a free slot an accept can lose a connection as it is dropped, like every ordinary one.
    let (scarce, free) = (dice.roll(4) == 0, (settings.completions as usize).saturating_sub(2));
    let mut hours: Vec<_> = (0..if scarce { free + 1 } else { 0 }).map(|_| ring.start(Hour::new())).collect();
    faults::plant([0, 0, 3, 8][dice.roll(4)], seed);
    let handles = [listener.clone(), listener.again()?, listener];
    let (mut tasks, mut clients, mut got) = (Vec::new(), Vec::new(), Vec::new());
    let start = Instant::now();
    while got.len() < CONNECTIONS as usize {
        assert!(start.elapsed() < LONG, "seed {seed}: {} of {}, {} wait, {settings:?}", got.len(), clients.len(), tasks.len());
        if clients.len() < CONNECTIONS as usize && dice.roll(2) == 0 {
            for _ in 0..=dice.roll(6).min(CONNECTIONS as usize - clients.len() - 1) {
                clients.push(handles[0].client(clients.len() as u32)?);
            }
        }
        if tasks.len() < 1 + dice.roll(4) {
            let handle = &handles[dice.roll(handles.len())];
            tasks.push(Task { future: Box::pin(handle.clone().take()), flag: Arc::new(Flag(true.into())) });
        }
        if !scarce && dice.roll(4) == 0 {
            // Also one that was just woken.
            drop(tasks.swap_remove(dice.roll(tasks.len())));
        }
        if dice.roll(20) == 0 {
            hours.pop();
        }
        let mut index = 0;
        while index < tasks.len() {
            // Now and then nobody runs for a while.
            if tasks[index].is_woken() && dice.roll(8) > 0 {
                match tasks[index].poll() {
                    Poll::Ready(Ok(server)) => {
                        got.push(server);
                        drop(tasks.swap_remove(index));
                        continue;
                    }
                    // The queue of the ring is full, and it was refused.
                    Poll::Ready(Err(error)) => {
                        let refused = [ErrorKind::WouldBlock, ErrorKind::ResourceBusy, ErrorKind::Interrupted];
                        assert!(refused.contains(&error.kind()), "seed {seed}: {error}");
                        drop(tasks.swap_remove(index));
                        continue;
                    }
                    Poll::Pending => {}
                }
            }
            index += 1;
        }
        let idle = !tasks.is_empty() && tasks.iter().all(|task| !task.is_woken());
        // A connection that waits has to wake somebody: to sleep for longer than the whole time is to sleep over it.
        let comes = clients.len() == CONNECTIONS as usize && idle && (!scarce || hours.len() < free) && got.len() < clients.len();
        let _ = ring.park_timeout(if comes { LONG * 2 } else { Duration::ZERO });
    }
    faults::plant(0, 0);
    // Their slots are for the reads.
    drop(hours);
    let mut numbers = block_on(&ring, async {
        let mut numbers = Vec::new();
        for server in &got {
            numbers.push(L::number(server, &clients).await?);
        }
        Test::Ok(numbers)
    })?;
    numbers.sort_unstable();
    assert_eq!(numbers, (0..CONNECTIONS).collect::<Vec<_>>(), "seed {seed}");
    drop(tasks);
    // Closed at once, without a port that is kept for a minute.
    for client in &clients {
        let now = libc::linger { l_onoff: 1, l_linger: 0 };
        // SAFETY: an open socket, and a value with its size.
        unsafe {
            libc::setsockopt(client.as_raw_fd(), libc::SOL_SOCKET, libc::SO_LINGER, (&raw const now).cast(), size_of_val(&now) as u32)
        };
    }
    drop(clients);
    Ok(())
}

#[test]
fn every_connection_is_taken_once() -> Test {
    if std::env::var_os("GK_ALONE").is_none() {
        // It counts the open files of the process.
        let this =
            Command::new(std::env::current_exe()?).args(["--exact", "every_connection_is_taken_once"]).env("GK_ALONE", "1").output()?;
        assert!(this.status.success(), "{}", String::from_utf8_lossy(&this.stdout));
        return Ok(());
    }
    // UNWRAP: does not panic. Without the variable, or with something else in it, the usual number.
    let asked = |name, usual| std::env::var(name).ok().and_then(|number| number.parse().ok()).unwrap_or(usual);
    let (first, count) = (asked("ACCEPT_FIRST", 1), asked("ACCEPT_SEEDS", 60));
    let before = open_files()?;
    for seed in first..first + count {
        if seed % 2 == 0 { storm::<UnixListener>(seed) } else { storm::<TcpListener>(seed) }?;
    }
    assert_eq!(open_files()?, before, "files that were not closed");
    Ok(())
}
