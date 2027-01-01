//! The sockets of `net` do what those of the standard library do: the same scenarios run on both, and what they saw is compared.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    fmt, io,
    os::fd::{AsFd, AsRawFd},
    path::PathBuf,
    sync::atomic::{AtomicU32, Ordering::Relaxed},
    thread::JoinHandle,
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler, SqPoll, TaskRun};

/// What a scenario saw, step by step.
#[derive(Default)]
struct Log(Vec<String>);

impl Log {
    fn note(&mut self, step: &str, seen: impl fmt::Debug) {
        self.0.push(format!("{step}: {seen:?}"));
    }

    /// A result: an error by its kind and number, or its text if it has no number. That of a connection that took too long we cannot make.
    fn told<T: fmt::Debug>(&mut self, step: &str, result: io::Result<T>) {
        match result {
            Ok(value) => self.note(step, value),
            Err(error) if error.raw_os_error().is_some() || error.kind() == io::ErrorKind::TimedOut => {
                self.note(step, (error.kind(), error.raw_os_error()));
            }
            Err(error) => self.note(step, (error.kind(), error.to_string())),
        }
    }
}

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// Write `bytes` to `socket` from another thread, after `wait`.
fn later(socket: &impl AsFd, wait: Duration, bytes: &'static [u8]) -> io::Result<JoinHandle<io::Result<()>>> {
    let mut socket = std::fs::File::from(socket.as_fd().try_clone_to_owned()?);
    Ok(std::thread::spawn(move || {
        std::thread::sleep(wait);
        io::Write::write_all(&mut socket, bytes)
    }))
}

/// A directory for sockets, removed at the end.
struct Place(PathBuf);

impl Place {
    fn new(what: &str) -> io::Result<Self> {
        static COUNT: AtomicU32 = AtomicU32::new(0);
        let number = COUNT.fetch_add(1, Relaxed);
        let place = Self(std::env::temp_dir().join(format!("gk-as-std-{}-{number}-{what}", std::process::id())));
        std::fs::create_dir(&place.0)?;
        Ok(place)
    }

    fn at(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    fn name(&self, name: &str) -> String {
        format!("{}/{name}", self.0.display())
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// How the socket was made: whether its address can be used again at once, and is shared, whether it listens and for how many connections, and
/// whether it is closed on `exec`.
fn made_as(socket: &impl AsRawFd) -> io::Result<[i32; 5]> {
    let option = |level, name| {
        let (mut value, mut len) = ([0i32; 64], 256);
        // SAFETY: the kernel writes at most `len` bytes, which are there.
        let got = unsafe { libc::getsockopt(socket.as_raw_fd(), level, name, value.as_mut_ptr().cast(), &raw mut len) };
        if got < 0 { Err(io::Error::last_os_error()) } else { Ok(value) }
    };
    let flag = |name| option(libc::SOL_SOCKET, name).map(|value| value[0]);
    // A TCP listener has its limit in `tcpi_sacked`, 28 bytes from the start. Others have no such option.
    let waiting = option(libc::IPPROTO_TCP, libc::TCP_INFO).map_or(0, |info| info[7]);
    // SAFETY: a plain call on an open file.
    let on_exec = unsafe { libc::fcntl(socket.as_raw_fd(), libc::F_GETFD) };
    Ok([flag(libc::SO_REUSEADDR)?, flag(libc::SO_REUSEPORT)?, flag(libc::SO_ACCEPTCONN)?, waiting, on_exec])
}

/// How many bytes a result speaks of.
trait Count {
    fn count(&self, room: usize) -> usize;
}

impl Count for usize {
    fn count(&self, _room: usize) -> usize {
        *self
    }
}

impl<A> Count for (usize, A) {
    fn count(&self, _room: usize) -> usize {
        self.0
    }
}

/// `read_exact` fills all of it.
impl Count for () {
    fn count(&self, room: usize) -> usize {
        room
    }
}

/// Of the buffers `bufs`, one after the other, what holds the first `n` bytes.
fn filled(mut n: usize, bufs: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
    let mut part = |mut buf: Vec<u8>| {
        buf.truncate(n);
        n -= buf.len();
        buf
    };
    bufs.into_iter().map(&mut part).collect()
}

/// The sockets of the standard library.
mod on_std {
    use std::{
        io::{IoSlice, IoSliceMut, Read as _, Write as _},
        net::{Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
        os::{
            linux::net::{SocketAddrExt as _, TcpStreamExt as _},
            unix::net::{UnixDatagram, UnixListener, UnixStream},
        },
    };

    use super::*;

    pub type Ring<'a> = ();

    macro_rules! new {
        ($ring:ident, $make:expr) => {{
            let () = $ring;
            $make
        }};
    }
    macro_rules! wait {
        ($ring:ident, $make:expr) => {
            new!($ring, $make)
        };
        ($call:expr) => {
            $call
        };
    }
    macro_rules! get {
        ($from:ident.$how:ident($room:expr)) => {{
            let mut buf = vec![0; $room];
            let result = (&$from).$how(&mut buf);
            result.map(|seen| {
                buf.truncate(Count::count(&seen, $room));
                (seen, buf)
            })
        }};
    }
    macro_rules! put {
        ($to:ident.$how:ident($bytes:expr $(, $address:expr)?)) => {
            (&$to).$how($bytes $(, $address)?)
        };
    }
    macro_rules! get_all {
        ($from:ident.$how:ident($rooms:expr)) => {{
            let mut bufs: Vec<Vec<u8>> = $rooms.into_iter().map(|room| vec![0; room]).collect();
            let result = {
                let mut slices: Vec<_> = bufs.iter_mut().map(|buf| IoSliceMut::new(buf)).collect();
                (&$from).$how(&mut slices)
            };
            result.map(|n| (n, filled(n, bufs)))
        }};
    }
    macro_rules! put_all {
        ($to:ident.$how:ident($pieces:expr)) => {{
            let pieces: [&[u8]; _] = $pieces;
            (&$to).$how(&pieces.map(IoSlice::new))
        }};
    }
    macro_rules! get_to_end {
        ($from:ident) => {{
            let mut buf = Vec::new();
            (&$from).read_to_end(&mut buf).map(|n| (n, buf))
        }};
    }

    include!("as_std/scenarios.rs");
}

/// Ours.
mod on_ring {
    use std::{
        net::{Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr},
        os::linux::net::SocketAddrExt as _,
    };

    use gatotkaca_iouring_contracts::socket::{Linger, SocketOptions};
    use gatotkaca_iouring_core::ring::Handle;
    use gatotkaca_iouring_streams::net::{TcpListener, TcpStream, UdpSocket, UnixDatagram, UnixListener, UnixStream};

    use super::*;

    pub type Ring<'a> = &'a Handle;

    /// Options that change nothing: every other time there is one, with which the socket is looked at once it is made.
    fn options() -> SocketOptions {
        static COUNT: AtomicU32 = AtomicU32::new(0);
        if COUNT.fetch_add(1, Relaxed).is_multiple_of(2) { SocketOptions::new() } else { SocketOptions::new().linger(Linger::Off) }
    }

    macro_rules! new {
        // What is made without an address takes no options.
        ($ring:ident, $type:ident::pair()) => {
            $type::pair($ring)
        };
        ($ring:ident, $type:ident::unbound()) => {
            $type::unbound($ring)
        };
        ($ring:ident, $type:ident::$make:ident($($argument:expr),*)) => {
            $type::$make($ring $(, $argument)*, &options())
        };
    }
    macro_rules! wait {
        ($ring:ident, $type:ident::$make:ident($($argument:expr),*)) => {
            $type::$make($ring $(, $argument)*, &options()).await
        };
        ($call:expr) => {
            $call.await
        };
    }
    macro_rules! get {
        ($from:ident.$how:ident($room:expr)) => {{
            let (result, buf) = $from.$how(vec![0xAA; $room]).await;
            if let Ok(seen) = &result {
                assert_eq!(buf.len(), Count::count(seen, $room), "the buffer has what came");
            }
            result.map(|seen| (seen, buf))
        }};
    }
    macro_rules! put {
        ($to:ident.$how:ident($bytes:expr $(, $address:expr)?)) => {{
            let bytes: &[u8] = $bytes;
            let (result, back) = $to.$how(bytes.to_vec() $(, $address)?).await;
            assert!(back == bytes, "the buffer comes back");
            result
        }};
    }
    macro_rules! get_all {
        ($from:ident.$how:ident($rooms:expr)) => {{
            let bufs: Vec<Vec<u8>> = $rooms.into_iter().map(|room| Vec::with_capacity(room)).collect();
            let (result, bufs) = $from.$how(bufs).await;
            result.map(|n| {
                assert_eq!(bufs, filled(n, bufs.clone()));
                (n, bufs)
            })
        }};
    }
    macro_rules! put_all {
        ($to:ident.$how:ident($pieces:expr)) => {{
            let pieces: [&[u8]; _] = $pieces;
            $to.$how(pieces.map(<[u8]>::to_vec).to_vec()).await.0
        }};
    }
    macro_rules! get_to_end {
        ($from:ident) => {{
            let (result, buf) = $from.read_to_end(Vec::new()).await;
            result.map(|n| (n, buf))
        }};
    }

    include!("as_std/scenarios.rs");
}

/// What is different in `ours`.
fn compare(theirs: &[String], ours: &[String], what: &str) {
    let different: Vec<_> = theirs.iter().zip(ours).filter(|(theirs, ours)| theirs != ours).collect();
    assert!(different.is_empty() && ours.len() == theirs.len(), "{what}, theirs and ours: {different:#?}");
}

#[test]
fn the_sockets_do_what_those_of_the_standard_library_do() -> Test {
    let settings = [
        GkRingBuilder::new(),
        GkRingBuilder::new().entries(2).completions(4),
        GkRingBuilder::new().task_run(TaskRun::Immediate),
        GkRingBuilder::new().sq_poll(SqPoll::On { idle: ms(20) }),
        GkRingBuilder::new().accept_multishot(true).udp_recv_from_multishot(true),
        GkRingBuilder::new()
            .accept_multishot(true)
            .accept_ahead(1)
            .udp_recv_from_multishot(true)
            .udp_recv_from_ahead(1)
            .pool_buffers(1)
            .entries(2)
            .completions(4),
        GkRingBuilder::new().udp_recv_from_multishot(true).task_run(TaskRun::Immediate),
        GkRingBuilder::new().udp_recv_from_multishot(true).sq_poll(SqPoll::On { idle: ms(20) }),
    ];
    // They mostly wait for limits of time: so all at once, each on a thread of its own.
    let theirs = std::thread::spawn(|| block_on(&Scheduler::new(8)?, on_std::all(())));
    let ours = settings.map(|settings| {
        let what = format!("{settings:?}");
        let thread = std::thread::spawn(move || {
            let ring = Scheduler::build(&settings, ())?;
            block_on(&ring, on_ring::all(&ring))
        });
        (what, thread)
    });
    let theirs = join(theirs)??;
    assert!(theirs.len() > 170, "{} steps", theirs.len());
    for (what, thread) in ours {
        compare(&theirs, &join(thread)??, &what);
    }
    if std::env::var_os("SHOW").is_some() {
        println!("{}", theirs.join("\n"));
    }
    Ok(())
}
