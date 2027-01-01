//! The same random calls on a pair of sockets of the standard library and on a pair of ours: each has to tell the same. What `as_std.rs` does with
//! chosen steps, this does with those that nobody thought of.
//!
//! `AS_STD_SEEDS=20000` looks longer, and `AS_STD_FIRST=<seed>` begins at a seed that failed.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    io::{self, IoSlice, IoSliceMut, Read as _, Write as _},
    net::Shutdown,
    os::unix::net as std_unix,
    sync::atomic::{AtomicU32, Ordering::Relaxed},
    time::Duration,
};

use common::*;
use gatotkaca_iouring_contracts::buf::IoBufMut as _;
use gatotkaca_iouring_core::ring::Handle;
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler, SqPoll, TaskRun};
use gatotkaca_iouring_streams::net;

/// xorshift64*.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 16) as usize % sides
    }
}

#[derive(Clone, Copy, Debug)]
enum Step {
    Write(usize),
    WriteAll(usize),
    WriteVectored(usize, usize),
    Read(usize),
    ReadExact(usize),
    ReadVectored(usize, usize),
    ReadToEnd,
    Shutdown(Shutdown),
    NonBlocking(bool),
    /// In milliseconds.
    ReadLimit(u64),
    WriteLimit(u64),
    TakeError,
    /// Drop the socket and go on with another descriptor for it.
    Again,
    /// A new pair takes the place of this one.
    New,
}

impl Step {
    /// Over TCP how much fits at once is a matter of time, so only `small` amounts tell the same.
    fn any(dice: &mut Dice, small: bool) -> Self {
        let size = [0, 1, 7, 300, 5_000, 90_000, 400_000][dice.roll(if small { 4 } else { 7 })];
        let part = 1 + dice.roll(3);
        match dice.roll(26) {
            0..=4 => Self::Write(size),
            5 => Self::WriteAll(size),
            6 | 7 => Self::WriteVectored(size, part),
            // A read of nothing over TCP is known to tell something else (`net`, "What is different").
            8..=13 => Self::Read(size.max(small.into())),
            14 | 15 => Self::ReadExact(size),
            16..=18 => Self::ReadVectored(size, part),
            19 => [Self::ReadToEnd, Self::Shutdown(Shutdown::Both), Self::Shutdown(Shutdown::Read)][dice.roll(3)],
            20 => Self::Shutdown(Shutdown::Write),
            21 => Self::NonBlocking(dice.roll(2) == 0),
            22 => Self::ReadLimit(1 + dice.roll(6) as u64),
            23 => Self::WriteLimit(1 + dice.roll(6) as u64),
            24 => [Self::TakeError, Self::Again][dice.roll(2)],
            _ => [Self::New, Self::TakeError][dice.roll(2)],
        }
    }
}

/// What a call told: how much, or the kind of the error, and the bytes, which are told by their sum.
fn told<T: std::fmt::Debug>(result: &io::Result<T>, bytes: &[u8]) -> String {
    let sum = bytes.iter().fold(bytes.len() as u64, |sum, byte| sum.wrapping_mul(31).wrapping_add(u64::from(*byte)));
    match result {
        Ok(value) => format!("{value:?} {sum:x}"),
        Err(error) => format!("{:?} {:?} {sum:x}", error.kind(), error.raw_os_error()),
    }
}

fn pieces(bytes: &[u8], count: usize) -> Vec<Vec<u8>> {
    let len = bytes.len().div_ceil(count).max(1);
    let mut pieces: Vec<Vec<u8>> = bytes.chunks(len).map(<[u8]>::to_vec).collect();
    pieces.push(Vec::new());
    pieces
}

/// A limit for each call, so that none waits for good.
const LIMIT: Duration = Duration::from_millis(4);

/// Runs the steps on `$std`, and as `ours` on `$ours`.
macro_rules! run {
    ($name:ident, $std:ty, $ours:ty, $std_pair:expr, $our_pair:expr) => {
        mod $name {
            use super::*;

            pub fn std(steps: &[(usize, Step, u8)]) -> Test<Vec<String>> {
                let new = || -> Test<[$std; 2]> {
                    let pair: ($std, $std) = $std_pair()?;
                    for socket in [&pair.0, &pair.1] {
                        socket.set_read_timeout(Some(LIMIT))?;
                        socket.set_write_timeout(Some(LIMIT))?;
                    }
                    Ok([pair.0, pair.1])
                };
                let mut pair = new()?;
                let mut log = Vec::new();
                for &(at, step, fill) in steps {
                    let mut socket = &pair[at];
                    log.push(match step {
                        Step::Write(len) => told(&socket.write(&vec![fill; len]), &[]),
                        Step::WriteAll(len) => told(&socket.write_all(&vec![fill; len]), &[]),
                        Step::WriteVectored(len, count) => {
                            let pieces = pieces(&vec![fill; len], count);
                            told(&socket.write_vectored(&pieces.iter().map(|piece| IoSlice::new(piece)).collect::<Vec<_>>()), &[])
                        }
                        Step::Read(len) => {
                            let mut buf = vec![0; len];
                            let result = socket.read(&mut buf);
                            let came = result.as_ref().map_or(0, |n| *n);
                            told(&result, &buf[..came])
                        }
                        Step::ReadExact(len) => {
                            let mut buf = vec![0; len];
                            let result = socket.read_exact(&mut buf);
                            told(&result, if result.is_ok() { &buf } else { &[] })
                        }
                        Step::ReadVectored(len, count) => {
                            let mut pieces = pieces(&vec![0; len], count);
                            let result =
                                socket.read_vectored(&mut pieces.iter_mut().map(|piece| IoSliceMut::new(piece)).collect::<Vec<_>>());
                            let came = result.as_ref().map_or(0, |n| *n);
                            told(&result, &pieces.concat()[..came])
                        }
                        Step::ReadToEnd => {
                            let mut buf = Vec::new();
                            let result = socket.read_to_end(&mut buf);
                            told(&result, &buf)
                        }
                        Step::Shutdown(how) => told(&socket.shutdown(how), &[]),
                        Step::NonBlocking(on) => told(&socket.set_nonblocking(on), &[]),
                        Step::ReadLimit(ms) => told(&socket.set_read_timeout(Some(Duration::from_millis(ms))), &[]),
                        Step::WriteLimit(ms) => told(&socket.set_write_timeout(Some(Duration::from_millis(ms))), &[]),
                        Step::TakeError => told(&socket.take_error().map(|error| error.map(|error| error.kind())), &[]),
                        Step::Again => {
                            pair[at] = socket.try_clone()?;
                            String::new()
                        }
                        Step::New => {
                            pair = new()?;
                            String::new()
                        }
                    });
                }
                Ok(log)
            }

            pub async fn ours(ring: &Handle, steps: &[(usize, Step, u8)]) -> Test<Vec<String>> {
                let new = async || -> Test<[$ours; 2]> {
                    let pair: ($ours, $ours) = $our_pair(ring).await?;
                    for socket in [&pair.0, &pair.1] {
                        socket.set_read_timeout(Some(LIMIT))?;
                        socket.set_write_timeout(Some(LIMIT))?;
                    }
                    Ok([pair.0, pair.1])
                };
                let mut pair = new().await?;
                let mut log = Vec::new();
                for &(at, step, fill) in steps {
                    let socket = &pair[at];
                    log.push(match step {
                        Step::Write(len) => told(&socket.write(vec![fill; len]).await.0, &[]),
                        Step::WriteAll(len) => told(&socket.write_all(vec![fill; len]).await.0, &[]),
                        Step::WriteVectored(len, count) => told(&socket.write_vectored(pieces(&vec![fill; len], count)).await.0, &[]),
                        Step::Read(len) => {
                            let (result, part) = socket.read(vec![0; len].into_slice_mut(..len)?).await;
                            let buf = part.into_inner();
                            let came = result.as_ref().map_or(0, |n| *n);
                            told(&result, &buf[..came])
                        }
                        Step::ReadExact(len) => {
                            let (result, part) = socket.read_exact(vec![0; len].into_slice_mut(..len)?).await;
                            let buf = part.into_inner();
                            told(&result, if result.is_ok() { &buf } else { &[] })
                        }
                        Step::ReadVectored(len, count) => {
                            let mut parts = Vec::new();
                            for piece in pieces(&vec![0; len], count) {
                                let len = piece.len();
                                parts.push(piece.into_slice_mut(..len)?);
                            }
                            let (result, parts) = socket.read_vectored(parts).await;
                            let came = result.as_ref().map_or(0, |n| *n);
                            told(&result, &parts.into_iter().map(|part| part.into_inner()).collect::<Vec<_>>().concat()[..came])
                        }
                        Step::ReadToEnd => {
                            let (result, buf) = socket.read_to_end(Vec::new()).await;
                            told(&result, &buf)
                        }
                        Step::Shutdown(how) => told(&socket.shutdown(how), &[]),
                        Step::NonBlocking(on) => told(&socket.set_nonblocking(on), &[]),
                        Step::ReadLimit(ms) => told(&socket.set_read_timeout(Some(Duration::from_millis(ms))), &[]),
                        Step::WriteLimit(ms) => told(&socket.set_write_timeout(Some(Duration::from_millis(ms))), &[]),
                        Step::TakeError => told(&socket.take_error().map(|error| error.map(|error| error.kind())), &[]),
                        Step::Again => {
                            pair[at] = socket.try_clone()?;
                            String::new()
                        }
                        Step::New => {
                            pair = new().await?;
                            String::new()
                        }
                    });
                }
                Ok(log)
            }
        }
    };
}

fn std_tcp() -> Test<(std::net::TcpStream, std::net::TcpStream)> {
    let pair = tcp_pair()?;
    pair.0.set_nodelay(true)?;
    pair.1.set_nodelay(true)?;
    Ok(pair)
}

async fn our_tcp(ring: &Handle) -> Test<(net::TcpStream, net::TcpStream)> {
    let (one, other) = std_tcp()?;
    Ok((net::TcpStream::from_std(ring, one)?, net::TcpStream::from_std(ring, other)?))
}

fn std_unix_pair() -> Test<(std_unix::UnixStream, std_unix::UnixStream)> {
    Ok(std_unix::UnixStream::pair()?)
}

async fn our_unix(ring: &Handle) -> Test<(net::UnixStream, net::UnixStream)> {
    Ok(net::UnixStream::pair(ring)?)
}

run!(tcp, std::net::TcpStream, net::TcpStream, std_tcp, our_tcp);
run!(unix, std_unix::UnixStream, net::UnixStream, std_unix_pair, our_unix);

#[derive(Clone, Copy, Debug)]
enum Message {
    Send(usize),
    SendTo(usize),
    Recv(usize),
    RecvFrom(usize),
    /// Only with UDP: elsewhere it is unstable, and ours has none.
    Peek(usize),
    PeekFrom(usize),
    NonBlocking(bool),
    /// In milliseconds.
    ReadLimit(u64),
    WriteLimit(u64),
    TakeError,
    Again,
    New,
}

impl Message {
    fn any(dice: &mut Dice) -> Self {
        let size = [0, 1, 7, 300, 5_000][dice.roll(5)];
        match dice.roll(27) {
            0..=5 => Self::Send(size),
            6..=9 => Self::SendTo(size),
            10..=13 => Self::Recv(size),
            14..=17 => Self::RecvFrom(size),
            18 | 19 => Self::Peek(size),
            20 => Self::PeekFrom(size),
            21 | 22 => Self::NonBlocking(dice.roll(2) == 0),
            23 => Self::ReadLimit(1 + dice.roll(6) as u64),
            24 => Self::WriteLimit(1 + dice.roll(6) as u64),
            25 => [Self::TakeError, Self::Again][dice.roll(2)],
            _ => Self::New,
        }
    }
}

/// `$wait` is what follows a call that can wait, `$give` makes a buffer to receive into and `$got` finds what is in it.
macro_rules! messages {
    ($new:expr, $steps:ident, $peek:tt, |$socket:ident, $peer:ident| $send_to:expr, ($($wait:tt)*), $receive:ident, $send:ident) => {{
        let mut pair = $new;
        let mut log = Vec::new();
        for &(at, step, fill) in $steps {
            let ($socket, $peer) = (&pair[at], &pair[1 - at]);
            log.push(match step {
                Message::Send(len) => $send!($socket.send(vec![fill; len])),
                Message::SendTo(len) => $send_to(vec![fill; len])$($wait)*,
                Message::Recv(len) => $receive!($socket, recv, len, |n| (n, true)),
                Message::RecvFrom(len) => {
                    let from = format!("{:?}", $peer.local_addr()?);
                    $receive!($socket, recv_from, len, |(n, came_from)| (n, format!("{came_from:?}") == from))
                }
                Message::Peek(len) => messages!(@peek $peek len, $receive!($socket, peek, len, |n| (n, true))),
                Message::PeekFrom(len) => messages!(@peek $peek len, {
                    let from = format!("{:?}", $peer.local_addr()?);
                    $receive!($socket, peek_from, len, |(n, came_from)| (n, format!("{came_from:?}") == from))
                }),
                Message::NonBlocking(on) => told(&$socket.set_nonblocking(on), &[]),
                Message::ReadLimit(ms) => told(&$socket.set_read_timeout(Some(Duration::from_millis(ms))), &[]),
                Message::WriteLimit(ms) => told(&$socket.set_write_timeout(Some(Duration::from_millis(ms))), &[]),
                Message::TakeError => told(&$socket.take_error().map(|error| error.map(|error| error.kind())), &[]),
                Message::Again => {
                    pair[at] = $socket.try_clone()?;
                    String::new()
                }
                Message::New => {
                    pair = $new;
                    String::new()
                }
            });
        }
        Ok(log)
    }};
    (@peek yes $len:ident, $($peek:tt)*) => { $($peek)* };
    (@peek no $len:ident, $($peek:tt)*) => {{
        let _ = $len;
        String::new()
    }};

}

macro_rules! receive_std {
    ($socket:ident, $how:ident, $len:ident, $of:expr) => {{
        let mut buf = vec![0; $len];
        let result = $socket.$how(&mut buf).map($of);
        let came = result.as_ref().map_or(0, |(n, _)| *n);
        told(&result, &buf[..came])
    }};
}
macro_rules! receive_ours {
    ($socket:ident, $how:ident, $len:ident, $of:expr) => {{
        let (result, part) = $socket.$how(vec![0; $len].into_slice_mut(..$len)?).await;
        let (result, buf) = (result.map($of), part.into_inner());
        let came = result.as_ref().map_or(0, |(n, _)| *n);
        told(&result, &buf[..came])
    }};
}
macro_rules! send_std {
    ($socket:ident.$how:ident($bytes:expr $(, $to:expr)?)) => { told(&$socket.$how(&$bytes $(, $to)?), &[]) };
}
macro_rules! send_ours {
    ($socket:ident.$how:ident($bytes:expr $(, $to:expr)?)) => { told(&$socket.$how($bytes $(, $to)?).await.0, &[]) };
}

fn new_udp() -> Test<[std::net::UdpSocket; 2]> {
    let pair = [std::net::UdpSocket::bind("127.0.0.1:0")?, std::net::UdpSocket::bind("127.0.0.1:0")?];
    pair[0].connect(pair[1].local_addr()?)?;
    pair[1].connect(pair[0].local_addr()?)?;
    for socket in &pair {
        socket.set_read_timeout(Some(LIMIT))?;
        socket.set_write_timeout(Some(LIMIT))?;
    }
    Ok(pair)
}

fn new_datagrams() -> Test<[std_unix::UnixDatagram; 2]> {
    use std::os::linux::net::SocketAddrExt;
    static COUNT: AtomicU32 = AtomicU32::new(0);
    let new = || -> Test<_> {
        let name = format!("gk-as-std-{}-{}", std::process::id(), COUNT.fetch_add(1, Relaxed));
        let socket = std_unix::UnixDatagram::bind_addr(&std_unix::SocketAddr::from_abstract_name(name)?)?;
        socket.set_read_timeout(Some(LIMIT))?;
        socket.set_write_timeout(Some(LIMIT))?;
        Ok(socket)
    };
    let pair = [new()?, new()?];
    pair[0].connect_addr(&pair[1].local_addr()?)?;
    pair[1].connect_addr(&pair[0].local_addr()?)?;
    Ok(pair)
}

fn udp_std(steps: &[(usize, Message, u8)]) -> Test<Vec<String>> {
    messages!(
        new_udp()?,
        steps,
        yes,
        |socket, peer| |bytes: Vec<u8>| send_std!(socket.send_to(bytes, address(peer.local_addr()))),
        (),
        receive_std,
        send_std
    )
}

fn unix_std(steps: &[(usize, Message, u8)]) -> Test<Vec<String>> {
    messages!(
        new_datagrams()?,
        steps,
        no,
        |socket, peer| |bytes: Vec<u8>| send_std!(socket.send_to_addr(bytes, &name(peer.local_addr()))),
        (),
        receive_std,
        send_std
    )
}

async fn udp_ours(ring: &Handle, steps: &[(usize, Message, u8)]) -> Test<Vec<String>> {
    let new = || -> Test<[net::UdpSocket; 2]> {
        let [one, other] = new_udp()?;
        Ok([net::UdpSocket::from_std(ring, one)?, net::UdpSocket::from_std(ring, other)?])
    };
    messages!(new()?, steps, yes, |socket, peer| async |bytes: Vec<u8>| send_ours!(socket.send_to(bytes, address(peer.local_addr()))), (.await), receive_ours, send_ours)
}

async fn unix_ours(ring: &Handle, steps: &[(usize, Message, u8)]) -> Test<Vec<String>> {
    let new = || -> Test<[net::UnixDatagram; 2]> {
        let [one, other] = new_datagrams()?;
        Ok([net::UnixDatagram::from_std(ring, one)?, net::UnixDatagram::from_std(ring, other)?])
    };
    messages!(new()?, steps, no, |socket, peer| async |bytes: Vec<u8>| send_ours!(socket.send_to_addr(bytes, &name(peer.local_addr()))), (.await), receive_ours, send_ours)
}

fn address(address: io::Result<std::net::SocketAddr>) -> std::net::SocketAddr {
    address.unwrap_or(std::net::SocketAddr::from(([0, 0, 0, 0], 0))) // UNWRAP: does not panic. A bound socket has an address.
}

fn name(address: io::Result<std_unix::SocketAddr>) -> std_unix::SocketAddr {
    match address {
        Ok(address) => address,
        Err(error) => panic!("a bound socket has a name: {error}"),
    }
}

fn settings(dice: &mut Dice) -> GkRingBuilder {
    let settings = GkRingBuilder::new().entries(4).completions(4 << dice.roll(4)).timer_tick(Duration::from_micros(100));
    let settings = settings.udp_recv_from_multishot(dice.roll(2) == 0).udp_recv_from_ahead(1 + dice.roll(4) as u32);
    match dice.roll(5) {
        0 => settings.sq_poll(SqPoll::On { idle: Duration::from_millis(1) }),
        1 => settings.task_run(TaskRun::Immediate),
        2 => settings.task_run(TaskRun::Cooperative),
        _ => settings,
    }
}

/// On a thread without a ring: one that is closed interrupts what its thread waits in.
fn alone(work: impl FnOnce() -> Test<Vec<String>> + Send + 'static) -> Test<Vec<String>> {
    Ok(join(std::thread::spawn(move || work().map_err(|failure| format!("{failure:?}"))))?.map_err(io::Error::other)?)
}

fn compare(seed: u64, what: &str, steps: &[impl std::fmt::Debug], theirs: &[String], ours: &[String], settings: &GkRingBuilder) {
    if let Some(at) = theirs.iter().zip(ours).position(|(theirs, ours)| theirs != ours) {
        let shown: Vec<_> = (0..=at).map(|at| format!("{:?}: {} | {}", steps[at], theirs[at], ours[at])).collect();
        panic!("seed {seed}, {what}, {settings:?}, the standard library and ours:\n{}", shown.join("\n"));
    }
}

fn storm(seed: u64) -> Test {
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let settings = settings(&mut dice);
    let ring = Scheduler::build(&settings, ())?;
    let kind = dice.roll(5);
    if kind < 2 {
        let small = kind == 0;
        let steps: Vec<_> = (0..30).map(|number| (dice.roll(2), Step::any(&mut dice, small), number as u8 + 1)).collect();
        let for_std = steps.clone();
        let theirs = alone(move || if small { tcp::std(&for_std) } else { unix::std(&for_std) })?;
        let ours = if small { block_on(&ring, tcp::ours(&ring, &steps)) } else { block_on(&ring, unix::ours(&ring, &steps)) }?;
        compare(seed, if small { "TCP" } else { "Unix" }, &steps, &theirs, &ours, &settings);
    } else {
        let udp = kind < 4;
        let steps: Vec<_> = (0..30).map(|number| (dice.roll(2), Message::any(&mut dice), number as u8 + 1)).collect();
        let for_std = steps.clone();
        let theirs = alone(move || if udp { udp_std(&for_std) } else { unix_std(&for_std) })?;
        let ours = if udp { block_on(&ring, udp_ours(&ring, &steps)) } else { block_on(&ring, unix_ours(&ring, &steps)) }?;
        compare(seed, if udp { "UDP" } else { "Unix datagrams" }, &steps, &theirs, &ours, &settings);
    }
    Ok(())
}

#[test]
fn whatever_is_called_tells_the_same() -> Test {
    // UNWRAP: does not panic. Without the variable, or with something else in it, the usual number.
    let asked = |name, usual| std::env::var(name).ok().and_then(|number| number.parse().ok()).unwrap_or(usual);
    let (first, count) = (asked("AS_STD_FIRST", 1), asked("AS_STD_SEEDS", 60));
    for seed in first..first + count {
        storm(seed)?;
    }
    Ok(())
}
