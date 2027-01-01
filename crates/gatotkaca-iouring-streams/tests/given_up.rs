//! What is left behind by a call that was given up or ran out of time: connections, bytes, slots, files and memory.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    alloc::{GlobalAlloc, Layout, System},
    collections::BTreeSet,
    io::{self, ErrorKind, Write},
    net::{TcpStream as Client, UdpSocket as StdUdp},
    os::{
        fd::AsRawFd,
        linux::net::SocketAddrExt,
        unix::net::{SocketAddr as UnixAddress, UnixStream as UnixClient},
    },
    pin::{Pin, pin},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{
            AtomicIsize,
            Ordering::{Relaxed, SeqCst},
        },
    },
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::socket::SocketOptions;
use gatotkaca_iouring_core::ring::SharedFd;
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler};
use gatotkaca_iouring_streams::{
    MESSAGE_HEAD, Pool,
    net::{TcpListener, TcpStream, UdpSocket, UnixDatagram, UnixListener, UnixStream},
    read_file,
};

/// Counts the bytes that are allocated and not freed, on all threads.
struct Counting;

static LIVE: AtomicIsize = AtomicIsize::new(0);

// SAFETY: the allocator of the system does the work.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size() as isize, Relaxed);
        // SAFETY: the caller's promise.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size() as isize, Relaxed);
        // SAFETY: the caller's promise.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// The tests count the files and the memory of the process: one at a time.
static ONE: Mutex<()> = Mutex::new(());

fn alone() -> MutexGuard<'static, ()> {
    // UNWRAP: does not panic. A test that failed before did not break what is counted.
    ONE.lock().unwrap_or_else(PoisonError::into_inner)
}

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

fn open_files() -> io::Result<usize> {
    Ok(std::fs::read_dir("/proc/self/fd")?.count())
}

fn free_slots(ring: &Scheduler) -> usize {
    let open: Vec<_> = std::iter::from_fn(|| ring.open_inbox(Log::new(())).ok()).collect();
    let count = open.len();
    open.into_iter().for_each(|inbox| ring.close_inbox(inbox));
    count
}

/// Drive the ring until nothing comes for a moment.
fn settle(ring: &Scheduler) -> io::Result<()> {
    for _ in 0..3 {
        ring.park_timeout(ms(2))?;
    }
    Ok(())
}

/// Set the limit of time for a receive, and so for an accept, on a socket of the standard library.
fn limit(socket: &impl AsRawFd, micros: i64) {
    let time = libc::timeval { tv_sec: 0, tv_usec: micros };
    // SAFETY: an open socket, and a time with its size.
    let set = unsafe {
        libc::setsockopt(socket.as_raw_fd(), libc::SOL_SOCKET, libc::SO_RCVTIMEO, (&raw const time).cast(), size_of_val(&time) as u32)
    };
    assert_eq!(set, 0);
}

async fn number_tcp(server: &TcpStream) -> io::Result<u32> {
    let (result, bytes) = server.read_exact(vec![0; 4]).await;
    result?;
    Ok(bytes.iter().rev().fold(0, |number, byte| number << 8 | u32::from(*byte)))
}

async fn number_unix(server: &UnixStream) -> io::Result<u32> {
    let (result, bytes) = server.read_exact(vec![0; 4]).await;
    result?;
    Ok(bytes.iter().rev().fold(0, |number, byte| number << 8 | u32::from(*byte)))
}

const CLIENTS: u32 = 400;

/// Every connection is accepted once, whatever the time limit of the listener ends.
fn accepts_with_a_limit(multishot: bool) -> Test {
    let ring: Scheduler = Scheduler::build(&GkRingBuilder::new().entries(8).accept_multishot(multishot), ())?;
    let before = open_files()?;
    {
        let std = std::net::TcpListener::bind("127.0.0.1:0")?;
        limit(&std, 1_000);
        let address = std.local_addr()?;
        let listener = TcpListener::from_std(&ring, std)?;
        let thread = std::thread::spawn(move || {
            let mut clients = Vec::new();
            for number in 0..CLIENTS {
                let mut client = Client::connect(address)?;
                client.write_all(&number.to_le_bytes())?;
                clients.push(client);
                std::thread::sleep(Duration::from_micros(700 + 53 * u64::from(number % 23)));
            }
            io::Result::Ok(clients)
        });
        let (mut seen, mut over, start) = (Vec::new(), 0, Instant::now());
        block_on(&ring, async {
            while seen.len() < CLIENTS as usize {
                assert!(start.elapsed() < Duration::from_secs(20), "only {} of {CLIENTS} came, {over} limits", seen.len());
                match listener.accept().await {
                    Ok((server, _)) => {
                        server.set_read_timeout(None)?;
                        seen.push(number_tcp(&server).await?);
                    }
                    Err(error) if error.kind() == ErrorKind::WouldBlock => over += 1,
                    Err(error) => return Err(error.into()),
                }
            }
            Test::Ok(())
        })?;
        drop(join(thread)??);
        let all: BTreeSet<u32> = seen.iter().copied().collect();
        assert_eq!((all.len(), seen.len()), (CLIENTS as usize, CLIENTS as usize));
        assert!(over > 20, "the limit was over {over} times");
        drop(listener);
        settle(&ring)?;
    }
    assert_eq!(open_files()?, before, "files that were not closed");
    Ok(())
}

#[test]
fn a_time_limit_of_an_accept_loses_no_connection() -> Test {
    let _alone = alone();
    accepts_with_a_limit(false)
}

#[test]
fn a_time_limit_of_a_multishot_accept_loses_no_connection() -> Test {
    let _alone = alone();
    accepts_with_a_limit(true)
}

/// The same over a Unix socket.
fn unix_accepts_with_a_limit(multishot: bool) -> Test {
    let ring: Scheduler = Scheduler::build(&GkRingBuilder::new().entries(8).accept_multishot(multishot), ())?;
    let before = open_files()?;
    {
        let place = UnixAddress::from_abstract_name(format!("gk-hunt-{}-{multishot}", std::process::id()))?;
        let std = std::os::unix::net::UnixListener::bind_addr(&place)?;
        limit(&std, 1_000);
        let listener = UnixListener::from_std(&ring, std)?;
        let thread = std::thread::spawn(move || {
            let mut clients = Vec::new();
            for number in 0..CLIENTS {
                let mut client = UnixClient::connect_addr(&place)?;
                client.write_all(&number.to_le_bytes())?;
                clients.push(client);
                std::thread::sleep(Duration::from_micros(700 + 53 * u64::from(number % 23)));
            }
            io::Result::Ok(clients)
        });
        let (mut seen, mut over, start) = (Vec::new(), 0, Instant::now());
        block_on(&ring, async {
            while seen.len() < CLIENTS as usize {
                assert!(start.elapsed() < Duration::from_secs(20), "only {} of {CLIENTS} came, {over} limits", seen.len());
                match listener.accept().await {
                    Ok((server, _)) => {
                        server.set_read_timeout(None)?;
                        seen.push(number_unix(&server).await?);
                    }
                    Err(error) if error.kind() == ErrorKind::WouldBlock => over += 1,
                    Err(error) => return Err(error.into()),
                }
            }
            Test::Ok(())
        })?;
        drop(join(thread)??);
        let all: BTreeSet<u32> = seen.iter().copied().collect();
        assert_eq!((all.len(), seen.len()), (CLIENTS as usize, CLIENTS as usize));
        assert!(over > 20, "the limit was over {over} times");
        drop(listener);
        settle(&ring)?;
    }
    assert_eq!(open_files()?, before, "files that were not closed");
    Ok(())
}

#[test]
fn a_time_limit_of_a_unix_accept_loses_no_connection() -> Test {
    let _alone = alone();
    unix_accepts_with_a_limit(false)
}

#[test]
fn a_time_limit_of_a_multishot_unix_accept_loses_no_connection() -> Test {
    let _alone = alone();
    unix_accepts_with_a_limit(true)
}

/// Every message comes once and in order, whatever the time limit of the socket ends.
fn messages_with_a_limit(multishot: bool) -> Test {
    const MESSAGES: u32 = 1_500;
    let ring: Scheduler = Scheduler::build(&GkRingBuilder::new().entries(8).udp_recv_from_multishot(multishot), ())?;
    let server = UdpSocket::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
    server.set_read_timeout(Some(ms(1)))?;
    let client = StdUdp::bind("127.0.0.1:0")?;
    client.connect(server.local_addr()?)?;
    let thread = std::thread::spawn(move || {
        for number in 0..MESSAGES {
            client.send(&number.to_le_bytes())?;
            std::thread::sleep(Duration::from_micros(600 + 41 * u64::from(number % 29)));
        }
        io::Result::Ok(())
    });
    let (mut seen, mut over, start) = (Vec::new(), 0, Instant::now());
    block_on(&ring, async {
        while seen.len() < MESSAGES as usize {
            assert!(start.elapsed() < Duration::from_secs(20), "only {} of {MESSAGES} came, {over} limits", seen.len());
            let (result, bytes) = match seen.len() % 3 {
                0 => server.recv(Vec::with_capacity(8)).await,
                1 => {
                    let (result, bytes) = server.recv_from(Vec::with_capacity(8)).await;
                    (result.map(|(len, _)| len), bytes)
                }
                _ => {
                    // A look at it first, which may run out of time too.
                    let (peeked, bytes) = server.peek(Vec::with_capacity(8)).await;
                    match peeked {
                        Ok(_) => server.recv(bytes).await,
                        Err(error) => (Err(error), bytes),
                    }
                }
            };
            match result {
                Ok(4) => seen.push(bytes.iter().rev().fold(0, |number, byte| number << 8 | u32::from(*byte))),
                Ok(len) => panic!("a message of {len} bytes"),
                Err(error) if error.kind() == ErrorKind::WouldBlock => over += 1,
                Err(error) => return Err(error.into()),
            }
        }
        Test::Ok(())
    })?;
    join(thread)??;
    assert!(seen.iter().copied().eq(0..MESSAGES), "not each once and in order: {:?}", &seen[..seen.len().min(40)]);
    assert!(over > 20, "the limit was over {over} times");
    Ok(())
}

#[test]
fn a_time_limit_of_a_receive_loses_no_message() -> Test {
    let _alone = alone();
    messages_with_a_limit(false)
}

#[test]
fn a_time_limit_of_a_multishot_receive_loses_no_message() -> Test {
    let _alone = alone();
    messages_with_a_limit(true)
}

/// What came before the time was over is in the buffer, as the documentation of `read_exact` and `read_to_end` says.
#[test]
fn what_came_before_the_limit_is_in_the_buffer() -> Test {
    let _alone = alone();
    on_ring(|ring| {
        block_on(ring, async {
            let (here, there) = UnixStream::pair(ring)?;
            here.set_read_timeout(Some(ms(20)))?;
            there.write_all("abc").await.0?;
            let (result, buf) = here.read_exact(Vec::with_capacity(8)).await;
            assert_eq!(kind(result), Some(ErrorKind::WouldBlock));
            assert_eq!(buf, b"abc", "read_exact");
            there.write_all("defg").await.0?;
            let (result, buf) = here.read_to_end(b"01".to_vec()).await;
            assert_eq!(kind(result), Some(ErrorKind::WouldBlock));
            assert_eq!(buf, b"01defg", "read_to_end");
            Test::Ok(())
        })
    })
}

/// An accept that is done and whose future is dropped before it is polled again closes the connection.
#[test]
fn a_connection_of_an_accept_that_nobody_took_is_closed() -> Test {
    let _alone = alone();
    on_ring(|ring| {
        let listener = TcpListener::bind(ring, "127.0.0.1:0", &SocketOptions::new())?;
        let address = listener.local_addr()?;
        let (before, slots) = (open_files()?, free_slots(ring));
        for round in 0..300 {
            let mut accept = pin!(listener.accept());
            assert!(poll_once(&mut accept).is_pending());
            ring.submit()?;
            let client = Client::connect(address)?;
            if round % 2 == 0 {
                // It is done, and nobody asked for the result.
                settle(ring)?;
            }
            drop(client);
        }
        settle(ring)?;
        // Those that came after their accept was cancelled wait in the kernel.
        listener.set_nonblocking(true)?;
        while block_on(ring, listener.accept()).is_ok() {}
        settle(ring)?;
        assert_eq!((open_files()?, free_slots(ring)), (before, slots), "files and slots");
        Ok(())
    })
}

/// How much memory is in use after `rounds` of `cycle`, beyond what the first ones needed. `HUNT_ROUNDS` in the environment multiplies them.
fn growth(ring: &Scheduler, rounds: usize, mut cycle: impl FnMut(usize) -> Test) -> Test<isize> {
    // UNWRAP: does not panic. Without the variable, or with something else in it, the usual number: `HUNT_ROUNDS=20` is twenty times as many.
    let rounds = rounds * std::env::var("HUNT_ROUNDS").ok().and_then(|value| value.parse().ok()).unwrap_or(1);
    for round in 0..rounds / 4 {
        cycle(round)?;
    }
    settle(ring)?;
    let before = LIVE.load(Relaxed);
    for round in 0..rounds {
        cycle(round)?;
    }
    settle(ring)?;
    Ok(LIVE.load(Relaxed) - before)
}

/// Starting and giving up, again and again, leaves no memory, slot or file behind.
#[test]
fn giving_up_again_and_again_leaves_nothing() -> Test {
    let _alone = alone();
    for (multishot, slots) in [(false, 8), (true, 8), (true, 2)] {
        let settings =
            GkRingBuilder::new().entries(slots).completions(slots).accept_multishot(multishot).udp_recv_from_multishot(multishot);
        let ring: Scheduler = Scheduler::build(&settings, ())?;
        let listener = TcpListener::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
        let udp = UdpSocket::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
        let (here, there) = UnixStream::pair(&ring)?;
        // Once, for what is made at the first use.
        assert!(poll_once(&mut pin!(udp.recv(Vec::with_capacity(8)))).is_pending());
        assert!(poll_once(&mut pin!(listener.accept())).is_pending());
        settle(&ring)?;
        let (files, free) = (open_files()?, free_slots(&ring));
        for limited in [false, true] {
            let time = limited.then_some(ms(1));
            here.set_read_timeout(time)?;
            udp.set_read_timeout(time)?;
            let grown = growth(&ring, 2_000, |round| {
                {
                    let (mut accept, mut read, mut receive, mut peek) = (
                        pin!(listener.accept()),
                        pin!(here.read(Vec::with_capacity(8))),
                        pin!(udp.recv(Vec::with_capacity(8))),
                        pin!(udp.peek_from(Vec::with_capacity(8))),
                    );
                    for _ in 0..round % 3 {
                        let _ = (poll_once(&mut accept).is_pending(), poll_once(&mut read).is_pending());
                        let _ = (poll_once(&mut receive).is_pending(), poll_once(&mut peek).is_pending());
                        if round % 2 == 0 {
                            ring.submit()?;
                        }
                    }
                }
                if round % 5 == 0 {
                    ring.park_timeout(Duration::from_micros(300))?;
                } else {
                    ring.submit()?;
                }
                Ok(())
            })?;
            let start = Instant::now();
            while free_slots(&ring) < free && start.elapsed() < Duration::from_secs(5) {
                ring.park_timeout(ms(1))?;
            }
            assert_eq!((open_files()?, free_slots(&ring)), (files, free), "files and slots, {settings:?}, limited: {limited}");
            assert!(grown < 20_000, "{grown} bytes more are in use, multishot: {multishot}, slots: {slots}, limited: {limited}");
        }
        drop(there);
        // Nothing holds a handle of the sockets any more: each goes back to the standard library.
        settle(&ring)?;
        assert!(here.into_std().is_ok(), "the stream is held, {multishot}, {slots}");
        let (mut udp, mut listener) = (udp.into_std(), listener.into_std());
        for _ in 0..3 {
            // With multishot the first try stops the entry.
            settle(&ring)?;
            udp = udp.or_else(UdpSocket::into_std);
            listener = listener.or_else(TcpListener::into_std);
        }
        assert!(udp.is_ok() && listener.is_ok(), "held: UDP {}, the listener {}, {multishot}, {slots}", udp.is_err(), listener.is_err());
    }
    Ok(())
}

/// A future that is polled by hand, and no more once it is over.
struct Tried<F>(Pin<Box<F>>, bool);

impl<F: Future> Tried<F> {
    fn new(future: F) -> Self {
        Self(Box::pin(future), false)
    }

    fn poll(&mut self) {
        if !self.1 {
            self.1 = poll_once(&mut self.0).is_ready();
        }
    }
}

/// Wait until `ring` has `free` slots again and the process `files` open files.
fn all_back(ring: &Scheduler, files: usize, free: usize, what: &str) -> Test {
    let start = Instant::now();
    while (open_files()?, free_slots(ring)) != (files, free) && start.elapsed() < Duration::from_secs(5) {
        ring.park_timeout(ms(1))?;
    }
    assert_eq!((open_files()?, free_slots(ring)), (files, free), "files and slots after {what}");
    Ok(())
}

/// Sockets, streams and readers that are made, used for a moment and dropped, again and again.
#[test]
fn what_is_made_and_dropped_again_and_again_leaves_nothing() -> Test {
    let _alone = alone();
    let content: Vec<u8> = (0..300_000u32).map(|i| (i ^ i >> 8) as u8).collect();
    let path = std::env::temp_dir().join(format!("gk-hunt-{}", std::process::id()));
    std::fs::write(&path, &content)?;
    let file = SharedFd::new(std::fs::File::open(&path)?);
    std::fs::remove_file(&path)?;
    for (multishot, slots) in [(false, 16), (true, 16), (true, 4), (false, 4)] {
        let settings = GkRingBuilder::new()
            .entries(slots)
            .completions(slots)
            .accept_multishot(multishot)
            .udp_recv_from_multishot(multishot)
            .pool_buffers(4)
            .pool_buffer_size(MESSAGE_HEAD as u32 + 64)
            .file_chunk(1_000);
        let ring: Scheduler = Scheduler::build(&settings, ())?;
        let place = UnixAddress::from_abstract_name(format!("gk-hunt-{}-made-{multishot}-{slots}", std::process::id()))?;
        // Once, for what is made at the first use and stays.
        {
            let udp = UdpSocket::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
            assert!(poll_once(&mut pin!(udp.recv(Vec::with_capacity(8)))).is_pending());
        }
        settle(&ring)?;
        let (files, free) = (open_files()?, free_slots(&ring));
        let pool = Pool::new(&ring, 0)?;

        let grown = growth(&ring, 1_000, |round| {
            // A name of its own: the one before is closed only when the ring is driven after its accept was dropped.
            let place = UnixAddress::from_abstract_name(format!("gk-hunt-{}-{multishot}-{slots}-{round}", std::process::id()))?;
            let listener = UnixListener::bind_addr(&ring, &place, &SocketOptions::new())?;
            let _clients: Vec<_> = (0..round % 3).map(|_| UnixClient::connect_addr(&place)).collect();
            {
                let mut accept = Tried::new(listener.accept());
                for _ in 0..round % 4 {
                    accept.poll();
                    ring.submit()?;
                }
            }
            if round % 2 == 0 {
                ring.park_timeout(Duration::from_micros(200))?;
            }
            Ok(())
        })?;
        all_back(&ring, files, free, "listeners")?;
        assert!(grown < 20_000, "{grown} bytes more are in use after listeners, {multishot}, {slots}");

        let grown = growth(&ring, 1_000, |round| {
            let udp = UdpSocket::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
            let other = if round % 2 == 0 { udp.try_clone()? } else { udp.clone() };
            let client = StdUdp::bind("127.0.0.1:0")?;
            for _ in 0..round % 3 {
                client.send_to(b"some", udp.local_addr()?)?;
            }
            {
                let (mut receive, mut peek) =
                    (Tried::new(udp.recv(Vec::with_capacity(8))), Tried::new(other.peek_from(Vec::with_capacity(8))));
                for _ in 0..round % 4 {
                    receive.poll();
                    peek.poll();
                    ring.submit()?;
                }
            }
            if round % 5 < 2 {
                ring.park_timeout(Duration::from_micros(200))?;
            }
            Ok(())
        })?;
        all_back(&ring, files, free, "UDP sockets")?;
        assert!(grown < 20_000, "{grown} bytes more are in use after UDP sockets, {multishot}, {slots}");

        let grown = growth(&ring, 1_000, |round| {
            let (here, there) = UnixStream::pair(&ring)?;
            let (one, other) = UnixDatagram::pair(&ring)?;
            let (mut chunks, mut messages) = (pool.recv(&here), pool.recv_from(&one)?);
            for _ in 0..round % 3 {
                let _ = (poll_once(&mut pin!(there.write_all("some"))).is_pending(), poll_once(&mut pin!(other.send("some"))).is_pending());
            }
            for polls in 0..round % 4 {
                let _ = (poll_once(&mut pin!(chunks.next())).is_pending(), poll_once(&mut pin!(messages.next())).is_pending());
                if polls % 2 == 0 {
                    ring.park_timeout(Duration::from_micros(200))?;
                } else {
                    ring.submit()?;
                }
            }
            Ok(())
        })?;
        all_back(&ring, files, free, "streams of a pool")?;
        assert!(grown < 20_000, "{grown} bytes more are in use after streams of a pool, {multishot}, {slots}");

        let grown = growth(&ring, 1_000, |round| {
            let mut chunks = read_file(&ring, &file, ..);
            let mut at = 0;
            for polls in 0..round % 6 {
                if let Poll::Ready(chunk) = poll_once(&mut pin!(chunks.next())) {
                    let Some(chunk) = chunk? else { panic!("the file has more") };
                    assert!(chunk[..] == content[at..at + chunk.len()], "the bytes at {at}");
                    at += chunk.len();
                }
                if polls % 2 == 0 {
                    ring.park_timeout(Duration::from_micros(200))?;
                } else {
                    ring.submit()?;
                }
            }
            Ok(())
        })?;
        all_back(&ring, files, free, "readers of a file")?;
        assert!(grown < 20_000, "{grown} bytes more are in use after readers of a file, {multishot}, {slots}");

        let listener = UnixListener::bind_addr(&ring, &place, &SocketOptions::new())?;
        let tcp = std::net::TcpListener::bind("127.0.0.1:0")?;
        let address = tcp.local_addr()?;
        let (files, free) = (open_files()?, free_slots(&ring));
        let grown = growth(&ring, 1_000, |round| {
            {
                let options = SocketOptions::new();
                let (mut unix, mut tcp, mut limited) = (
                    Tried::new(UnixStream::connect_addr(&ring, &place, &options)),
                    Tried::new(TcpStream::connect(&ring, address, &options)),
                    Tried::new(TcpStream::connect_timeout(&ring, &address, Duration::from_micros(1 + round as u64 % 400), &options)),
                );
                for polls in 0..round % 4 {
                    unix.poll();
                    tcp.poll();
                    limited.poll();
                    if polls % 2 == 0 {
                        ring.park_timeout(Duration::from_micros(200))?;
                    } else {
                        ring.submit()?;
                    }
                }
            }
            // Room in the queues of the listeners.
            tcp.set_nonblocking(true)?;
            while tcp.accept().is_ok() {}
            listener.set_nonblocking(true)?;
            while block_on(&ring, listener.accept()).is_ok() {}
            Ok(())
        })?;
        all_back(&ring, files, free, "connects")?;
        assert!(grown < 20_000, "{grown} bytes more are in use after connects, {multishot}, {slots}");

        drop(pool);
        settle(&ring)?;
        assert!(Pool::new(&ring, 0).is_ok(), "the group is let go");
    }
    Ok(())
}

/// A stream of a pool whose chunk is an ordinary receive, as no buffer of the pool is free, and whose ring was closed by a shutdown that
/// did not wait: a call of `next` that begins then ends, as it does with a multishot entry.
fn a_call_after_the_ring_was_closed(give_up_first: bool, ordinary: bool, wait: Duration) -> Test {
    let settings = GkRingBuilder::new().entries(16).pool_buffers(1).pool_buffer_size(4).shutdown_wait(wait);
    let ring: Scheduler = Scheduler::build(&settings, ())?;
    let pool = Pool::new(&ring, 0)?;
    let (full, mut to_full) = std::os::unix::net::UnixStream::pair()?;
    let (idle, _to_idle) = std::os::unix::net::UnixStream::pair()?;
    let (full, idle) = (SharedFd::new(full), SharedFd::new(idle));
    let (mut holder, mut chunks) = (pool.recv(&full), pool.recv(&idle));
    if ordinary {
        // The only buffer of the pool waits in a stream that nobody asks.
        assert!(poll_once(&mut pin!(holder.next())).is_pending());
        to_full.write_all(b"word")?;
        settle(&ring)?;
    }
    let mut call = Box::pin(chunks.next());
    assert!(poll_once(&mut call).is_pending());
    settle(&ring)?;
    if give_up_first {
        drop(call);
        drop(ring);
    } else {
        drop(ring);
        drop(call);
    }
    for _ in 0..2 {
        let Poll::Ready(result) = poll_once(&mut pin!(chunks.next())) else { panic!("it would wait for ever") };
        assert_eq!(kind(result.map(drop)), Some(ErrorKind::NotConnected));
    }
    Ok(())
}

/// The control: with a multishot entry it ends.
#[test]
fn a_call_after_the_ring_was_closed_ends_with_a_multishot_entry() -> Test {
    let _alone = alone();
    a_call_after_the_ring_was_closed(true, false, Duration::ZERO)?;
    a_call_after_the_ring_was_closed(false, false, Duration::ZERO)?;
    // And with an ordinary receive, if the shutdown waited for it to be cancelled.
    a_call_after_the_ring_was_closed(true, true, ms(2_000))?;
    a_call_after_the_ring_was_closed(false, true, ms(2_000))
}

#[test]
fn a_call_after_the_ring_was_closed_ends_with_an_ordinary_receive_that_was_set_aside() -> Test {
    let _alone = alone();
    a_call_after_the_ring_was_closed(true, true, Duration::ZERO)
}

#[test]
fn a_call_after_the_ring_was_closed_ends_with_an_ordinary_receive() -> Test {
    let _alone = alone();
    a_call_after_the_ring_was_closed(false, true, Duration::ZERO)
}

/// The same for a reader of a file whose read ahead the kernel was not done with: here a pipe, which stands for a slow disk.
#[test]
fn a_call_of_a_reader_after_the_ring_was_closed_ends() -> Test {
    let _alone = alone();
    for wait in [ms(2_000), Duration::ZERO] {
        let ring: Scheduler = Scheduler::build(&GkRingBuilder::new().entries(16).shutdown_wait(wait), ())?;
        let (reader, _writer) = pipe()?;
        let file = SharedFd::new(std::os::fd::OwnedFd::from(reader));
        let mut chunks = read_file(&ring, &file, ..);
        assert!(poll_once(&mut pin!(chunks.next())).is_pending());
        settle(&ring)?;
        drop(ring);
        for _ in 0..2 {
            let Poll::Ready(result) = poll_once(&mut pin!(chunks.next())) else {
                panic!("it would wait for ever, after a shutdown of {wait:?}")
            };
            assert!(result.is_err(), "after a shutdown of {wait:?}");
        }
    }
    Ok(())
}

/// Poll `future` once, which has to wait, close the ring, and tell whether the task was woken and what a poll says then.
fn woken_by_the_end<T>(ring: Scheduler, future: impl Future<Output = io::Result<T>>) -> Test<(bool, Poll<Option<ErrorKind>>)> {
    let flag = Arc::new(Flag::default());
    let waker = Waker::from(flag.clone());
    let mut future = pin!(future);
    assert!(future.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
    settle(&ring)?;
    assert!(future.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
    flag.0.store(false, SeqCst);
    drop(ring);
    let woken = flag.0.load(SeqCst);
    Ok((woken, future.as_mut().poll(&mut Context::from_waker(&waker)).map(kind)))
}

/// A task that waits for what a multishot entry brings is woken when its ring is closed, and hears that it is: also if the shutdown did not
/// wait for the kernel.
fn who_waits_is_woken_when_the_ring_is_closed(wait: Duration) -> Test {
    let settings = GkRingBuilder::new().entries(16).accept_multishot(true).udp_recv_from_multishot(true).shutdown_wait(wait);
    let closed = (true, Poll::Ready(Some(ErrorKind::NotConnected)));
    let build = || Scheduler::build(&settings, ());

    let ring: Scheduler = build()?;
    let listener = TcpListener::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
    let accept = woken_by_the_end(ring, listener.accept())?;

    let ring: Scheduler = build()?;
    let udp = UdpSocket::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
    let receive = woken_by_the_end(ring, async { udp.recv(Vec::with_capacity(8)).await.0 })?;

    let ring: Scheduler = build()?;
    let (here, _there) = UnixStream::pair(&ring)?;
    let mut chunks = Pool::new(&ring, 0)?.recv(&here);
    let next = woken_by_the_end(ring, async { chunks.next().await.map(drop) })?;
    assert_eq!(
        [accept, receive, next],
        [closed; 3],
        "accept, receive and next of a pool: (woken, what a poll says), after a shutdown of {wait:?}"
    );
    Ok(())
}

/// The control: a shutdown that waits cancels the entry, and its end wakes the task.
#[test]
fn who_waits_is_woken_by_a_shutdown_that_waits() -> Test {
    let _alone = alone();
    who_waits_is_woken_when_the_ring_is_closed(ms(2_000))
}

#[test]
fn who_waits_is_woken_by_a_shutdown_that_does_not_wait() -> Test {
    let _alone = alone();
    who_waits_is_woken_when_the_ring_is_closed(Duration::ZERO)
}

/// Several tasks wait in the line of one listener. The end wakes the first, and each wakes the next as it leaves: all of them end, though each
/// is polled only when it was woken.
#[test]
fn all_who_wait_in_one_line_end_after_a_shutdown_that_does_not_wait() -> Test {
    let _alone = alone();
    let settings = GkRingBuilder::new().entries(16).accept_multishot(true).shutdown_wait(Duration::ZERO);
    let ring: Scheduler = Scheduler::build(&settings, ())?;
    let listener = TcpListener::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
    let mut tasks: Vec<_> = (0..3).map(|_| (Arc::new(Flag::default()), Some(Box::pin(listener.accept())))).collect();
    for (flag, accept) in &mut tasks {
        let waker = Waker::from(flag.clone());
        assert!(accept.as_mut().is_some_and(|accept| accept.as_mut().poll(&mut Context::from_waker(&waker)).is_pending()));
    }
    settle(&ring)?;
    tasks.iter().for_each(|(flag, _)| flag.0.store(false, SeqCst));
    drop(ring);
    let mut ended = Vec::new();
    for _ in 0..tasks.len() {
        for (flag, accept) in &mut tasks {
            if !flag.0.swap(false, SeqCst) {
                continue;
            }
            let waker = Waker::from(flag.clone());
            let polled = accept.as_mut().map(|accept| accept.as_mut().poll(&mut Context::from_waker(&waker)));
            if let Some(Poll::Ready(result)) = polled {
                ended.push(kind(result));
                *accept = None;
            }
        }
    }
    assert_eq!(ended, [Some(ErrorKind::NotConnected); 3]);
    Ok(())
}

/// The same for who waits for an operation of its own: the ordinary receive of a stream of a pool without a free buffer, and the read of a
/// file. A read of a socket is woken too, and has no result: its buffer cannot come back while the kernel may write to it.
#[test]
fn who_waits_for_an_operation_is_woken_by_a_shutdown_that_does_not_wait() -> Test {
    let _alone = alone();
    let settings = GkRingBuilder::new().entries(16).pool_buffers(1).pool_buffer_size(4).shutdown_wait(Duration::ZERO);
    let closed = (true, Poll::Ready(Some(ErrorKind::NotConnected)));

    let ring: Scheduler = Scheduler::build(&settings, ())?;
    let pool = Pool::new(&ring, 0)?;
    let (full, mut to_full) = std::os::unix::net::UnixStream::pair()?;
    let (idle, _to_idle) = std::os::unix::net::UnixStream::pair()?;
    let (full, idle) = (SharedFd::new(full), SharedFd::new(idle));
    let (mut holder, mut chunks) = (pool.recv(&full), pool.recv(&idle));
    // The only buffer of the pool waits in a stream that nobody asks.
    assert!(poll_once(&mut pin!(holder.next())).is_pending());
    to_full.write_all(b"word")?;
    settle(&ring)?;
    let next = woken_by_the_end(ring, async { chunks.next().await.map(drop) })?;

    let ring: Scheduler = Scheduler::build(&settings, ())?;
    let (reader, _writer) = pipe()?;
    let file = SharedFd::new(std::os::fd::OwnedFd::from(reader));
    let mut chunks = read_file(&ring, &file, ..);
    let of_a_file = woken_by_the_end(ring, async { chunks.next().await.map(drop) })?;

    let ring: Scheduler = Scheduler::build(&settings, ())?;
    let (here, _there) = UnixStream::pair(&ring)?;
    let read = woken_by_the_end(ring, async { here.read(Vec::with_capacity(8)).await.0 })?;
    assert_eq!(
        [next, of_a_file, read],
        [closed, closed, (true, Poll::Pending)],
        "next of a pool, of a file, and a read: (woken, what a poll says)"
    );
    Ok(())
}

/// An accept that is an operation of its own, and a connect: neither has a buffer of the caller, so both end when the ring was closed while the
/// kernel had them.
#[test]
fn an_accept_and_a_connect_end_after_a_shutdown_that_does_not_wait() -> Test {
    let _alone = alone();
    let settings = GkRingBuilder::new().entries(16).accept_multishot(false).shutdown_wait(Duration::ZERO);
    let closed = (true, Poll::Ready(Some(ErrorKind::NotConnected)));

    let ring: Scheduler = Scheduler::build(&settings, ())?;
    let listener = TcpListener::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
    let accept = woken_by_the_end(ring, listener.accept())?;

    // A listener that takes no more connections than the first: the kernel keeps the others waiting.
    let ring: Scheduler = Scheduler::build(&settings, ())?;
    let full = std::net::TcpListener::bind("127.0.0.1:0")?;
    // SAFETY: a plain call on an open socket.
    assert_eq!(unsafe { libc::listen(full.as_raw_fd(), 0) }, 0);
    let address = full.local_addr()?;
    let mut connected = Vec::new();
    let mut waits = Vec::new();
    for _ in 0..8 {
        // The call outlives the ring: so it has a handle of its own.
        let handle = (*ring).clone();
        let mut connect = Box::pin(async move { TcpStream::connect(&handle, address, &SocketOptions::new()).await });
        if connect.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending() {
            settle(&ring)?;
        }
        match connect.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(stream) => connected.push(stream?),
            Poll::Pending => {
                waits.push(connect);
                break;
            }
        }
    }
    let Some(connect) = waits.pop() else { panic!("every connect got through: {}", connected.len()) };
    let connect = woken_by_the_end(ring, connect)?;
    assert_eq!([accept, connect], [closed; 2], "accept and connect: (woken, what a poll says)");
    Ok(())
}

/// How many hold the waker of a task whose call was given up, after the ring was driven: nobody should.
fn holders_of_a_waker_that_gave_up<T>(ring: &Scheduler, future: impl Future<Output = T>) -> Test<usize> {
    let flag = Arc::new(Flag::default());
    {
        let waker = Waker::from(flag.clone());
        let mut future = pin!(future);
        assert!(future.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
        settle(ring)?;
        assert!(future.as_mut().poll(&mut Context::from_waker(&waker)).is_pending());
    }
    settle(ring)?;
    Ok(Arc::strong_count(&flag) - 1)
}

/// A call that was given up keeps nothing of its task: the waker is let go, and with it what the task holds.
#[test]
fn a_call_that_was_given_up_lets_go_of_the_waker() -> Test {
    let _alone = alone();
    let settings = GkRingBuilder::new().entries(16).accept_multishot(true).udp_recv_from_multishot(true);
    let ring: Scheduler = Scheduler::build(&settings, ())?;
    let listener = TcpListener::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
    let udp = UdpSocket::bind(&ring, "127.0.0.1:0", &SocketOptions::new())?;
    let (here, _there) = UnixStream::pair(&ring)?;
    let mut chunks = Pool::new(&ring, 0)?.recv(&here);
    let held = [
        holders_of_a_waker_that_gave_up(&ring, listener.accept())?,
        holders_of_a_waker_that_gave_up(&ring, udp.recv(Vec::with_capacity(8)))?,
        holders_of_a_waker_that_gave_up(&ring, here.read(Vec::with_capacity(8)))?,
        holders_of_a_waker_that_gave_up(&ring, chunks.next())?,
    ];
    assert_eq!(held, [0; 4], "holders of the waker after accept, receive, read and next of a pool");
    Ok(())
}
