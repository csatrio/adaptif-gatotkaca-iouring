//! Random work on random streams over one small pool: every byte arrives once and in order, chunks that are kept stay as they are, and in the
//! end every buffer is back. `STREAM_SEEDS=20000 cargo test --release -p gatotkaca-iouring-streams --test storm` runs it longer.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    io::{ErrorKind, Read as _, Write as _},
    os::{fd::OwnedFd, unix::net::UnixStream},
    pin::pin,
    task::Poll,
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_core::ring::SharedFd;
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler, SqPoll};
use gatotkaca_iouring_streams::{BytesMut, Pool, Receiver};

struct Random(u64);

impl Random {
    /// A number below `n`.
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

/// The byte at a place of the stream `id`: no two streams are alike.
fn byte(id: usize, at: usize) -> u8 {
    (at ^ at >> 7 ^ id.wrapping_mul(37)) as u8
}

struct Line {
    id: usize,
    chunks: Receiver<SharedFd>,
    writer: Writer,
    sent: usize,
    got: usize,
    /// The ring makes no room in a full queue: a call can end with `EBUSY`, and the next tries again.
    refuses: bool,
}

enum Writer {
    Pipe(std::io::PipeWriter),
    Socket(UnixStream),
    Closed,
}

impl Line {
    fn new(pool: &Pool, id: usize, socket: bool, refuses: bool) -> Test<Self> {
        let (chunks, writer) = if socket {
            let (here, there) = UnixStream::pair()?;
            (pool.recv(&SharedFd::new(here)), Writer::Socket(there))
        } else {
            let (here, there) = pipe()?;
            (pool.read(&SharedFd::new(OwnedFd::from(here))), Writer::Pipe(there))
        };
        Ok(Self { id, chunks, writer, sent: 0, got: 0, refuses })
    }

    /// Never more unread than fits a pipe, so that this does not wait.
    fn write(&mut self, len: usize) -> Test {
        let len = len.min(4000 - (self.sent - self.got).min(4000));
        let bytes: Vec<u8> = (self.sent..self.sent + len).map(|at| byte(self.id, at)).collect();
        match &mut self.writer {
            Writer::Pipe(writer) => writer.write_all(&bytes)?,
            Writer::Socket(writer) => writer.write_all(&bytes)?,
            Writer::Closed => return Ok(()),
        }
        self.sent += len;
        Ok(())
    }

    /// Poll for a chunk. Keeps some, with what is to be in them. True at the end.
    fn read(&mut self, random: &mut Random, kept: &mut Vec<(BytesMut, usize, usize)>) -> Test<bool> {
        let Poll::Ready(chunk) = poll_once(&mut pin!(self.chunks.next())) else { return Ok(false) };
        if self.refuses && chunk.as_ref().is_err_and(|error| error.kind() == ErrorKind::ResourceBusy) {
            return Ok(false);
        }
        let Some(chunk) = chunk? else {
            assert_eq!(self.got, self.sent, "stream {} ended early", self.id);
            assert!(matches!(self.writer, Writer::Closed));
            return Ok(true);
        };
        assert!(!chunk.is_empty());
        for (at, got) in chunk.iter().enumerate() {
            assert_eq!(*got, byte(self.id, self.got + at), "stream {} at {}", self.id, self.got + at);
        }
        let (at, len) = (self.got, chunk.len());
        self.got += len;
        match random.below(6) {
            0 => kept.push((chunk.split(), self.id, at)),
            1 => kept.push((chunk.split_to(len / 2), self.id, at)),
            2 => kept.push((std::mem::take(chunk), self.id, at)),
            _ => {}
        }
        Ok(false)
    }
}

fn storm(seed: u64) -> Test {
    let mut random = Random(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let count = 1 << random.below(5);
    let entries = 1 << random.below(5);
    let settings = GkRingBuilder::new()
        .entries(entries)
        .completions(entries * 2)
        .pool_buffers(count)
        .pool_ready(random.below(20) as u16)
        .pool_buffer_size(1 + random.below(600) as u32)
        .full_queue_submits(random.below(3) as u32)
        .cancel_retry([Duration::from_millis(1), Duration::ZERO, Duration::from_micros(30)][random.below(3)])
        .shutdown_poll([Duration::from_millis(10), Duration::ZERO, Duration::from_nanos(1)][random.below(3)])
        .stop_idle_multishot(random.below(4) > 0)
        .sq_poll(if random.below(16) == 0 { SqPoll::On { idle: Duration::from_millis(1) } } else { SqPoll::Off });
    let ring: Scheduler = Scheduler::build(&settings, ())?;
    let pool = Pool::new(&ring, 7)?;
    let (mut lines, mut kept, mut next, mut nops): (Vec<Line>, Vec<_>, usize, Vec<_>) = Default::default();
    for _ in 0..120 {
        let (which, few) = (random.below(lines.len().max(1)), lines.len() < 6);
        match (random.below(12), lines.get_mut(which)) {
            (0, _) | (_, None) if few => {
                lines.push(Line::new(&pool, next, random.below(2) == 0, settings.full_queue_submits == 0)?);
                next += 1;
            }
            (1, Some(line)) => line.writer = Writer::Closed,
            (2, Some(_)) => drop(lines.swap_remove(which)),
            (3, _) => nops.push(ring.start(Nop)),
            (4, _) => nops.clear(),
            (5 | 6, _) => ring.submit()?,
            (7 | 8, Some(line)) => line.write(random.below(2000))?,
            (_, Some(line)) => {
                if line.read(&mut random, &mut kept)? {
                    lines.swap_remove(which);
                }
            }
            _ => {}
        }
    }
    drop(nops);
    // Whatever was left comes, and the end of each. Nobody is woken here: each is looked at after every round.
    for line in &mut lines {
        line.writer = Writer::Closed;
    }
    // With chunks of one byte much can be left. So it is stuck only if nothing comes.
    let (mut last, mut left) = (Instant::now(), usize::MAX);
    while !lines.is_empty() {
        let now = lines.iter().map(|line| line.sent - line.got).sum::<usize>() + lines.len();
        if now < left {
            (last, left) = (Instant::now(), now);
        }
        assert!(last.elapsed() < Duration::from_secs(5), "stuck with {}: {settings:?}", lines.len());
        let mut at = 0;
        while let Some(line) = lines.get_mut(at) {
            if line.read(&mut random, &mut kept)? {
                lines.swap_remove(at);
            } else {
                at += 1;
            }
        }
        ring.park_timeout(Duration::from_millis(1))?;
    }
    for (chunk, id, at) in &kept {
        assert!(chunk.iter().enumerate().all(|(i, got)| *got == byte(*id, at + i)), "written over");
    }
    // What was dropped is let go, and the group with the last of it.
    let start = Instant::now();
    let (here, there) = UnixStream::pair()?;
    let mut last = pool.recv(&SharedFd::new(here));
    while let Poll::Ready(refused) = poll_once(&mut pin!(last.next())) {
        assert_eq!(kind(refused.map(drop)), Some(ErrorKind::ResourceBusy));
        ring.park_timeout(Duration::from_millis(1))?;
    }
    drop((pool, last));
    there.set_nonblocking(true)?;
    while (&there).read(&mut [0]).is_err_and(|error| error.kind() == ErrorKind::WouldBlock) {
        assert!(start.elapsed() < Duration::from_secs(10), "a dropped stream goes on: {settings:?}");
        ring.park_timeout(Duration::from_millis(1))?;
    }
    while let Err(error) = Pool::new(&ring, 7) {
        assert!(error.raw_os_error() == Some(libc::EEXIST) && start.elapsed() < Duration::from_secs(10), "{error}: {settings:?}");
        ring.park_timeout(Duration::from_millis(1))?;
    }
    Ok(())
}

#[test]
fn every_byte_arrives_once_and_every_buffer_comes_back() -> Test {
    let seeds: u64 = match std::env::var("STREAM_SEEDS") {
        Ok(seeds) => seeds.parse()?,
        Err(_) => 300,
    };
    let threads: Vec<_> = (0..4)
        .map(|part| {
            std::thread::spawn(move || {
                for seed in (part..seeds).step_by(4) {
                    let result = std::panic::catch_unwind(|| storm(seed));
                    assert!(matches!(result, Ok(Ok(()))), "seed {seed}: {:?}", result.ok());
                }
            })
        })
        .collect();
    threads.into_iter().try_for_each(join)
}
