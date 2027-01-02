//! The same random calls on a file of the standard library and on one of ours, each with a file of its own on the disk: each call has to tell the
//! same and leave the position at the same place, and in the end both files have the same content.
//!
//! `FILE_SEEDS=20000` looks longer, and `FILE_FIRST=<seed>` begins at a seed that failed.
#![cfg(not(miri))] // io_uring is a system call miri does not know.

#[path = "../../gatotkaca-iouring-core/tests/common/mod.rs"]
mod common;

use std::{
    fmt::Debug,
    io::{self, IoSlice, IoSliceMut, Read as _, Seek as _, SeekFrom, Write as _},
    os::unix::fs::FileExt as _,
    path::{Path, PathBuf},
    time::Duration,
};

use common::*;
use gatotkaca_iouring_contracts::buf::IoBufMut as _;
use gatotkaca_iouring_core::ring::Handle;
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler, SqPoll, TaskRun};
use gatotkaca_iouring_streams::fs::{File, OpenOptions};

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
    Read(usize),
    ReadExact(usize),
    ReadVectored(usize, usize),
    ReadToEnd,
    ReadToString,
    ReadAt(usize, u64),
    ReadExactAt(usize, u64),
    Write(usize),
    WriteAll(usize),
    WriteVectored(usize, usize),
    WriteAt(usize, u64),
    WriteAllAt(usize, u64),
    Seek(SeekFrom),
    SeekRelative(i64),
    Rewind,
    SetLen(u64),
    Len,
    SyncAll,
    SyncData,
    /// Go on with another descriptor for the same open file.
    Again,
}

impl Step {
    fn any(dice: &mut Dice) -> Self {
        let size = [0, 1, 7, 300, 5_000, 70_000][dice.roll(6)];
        let place = [0, 1, 250, 4_096, 9_000, 200_000][dice.roll(6)];
        // What no file has.
        let offset = if dice.roll(20) == 0 { [i64::MAX as u64 + 1, u64::MAX][dice.roll(2)] } else { place };
        let part = 1 + dice.roll(3);
        match dice.roll(30) {
            0..=3 => Self::Read(size),
            4 | 5 => Self::ReadExact(size),
            6 | 7 => Self::ReadVectored(size, part),
            8 => Self::ReadToEnd,
            9 => Self::ReadToString,
            10 | 11 => Self::ReadAt(size, offset),
            12 => Self::ReadExactAt(size, offset),
            13..=15 => Self::Write(size),
            16 => Self::WriteAll(size),
            17 | 18 => Self::WriteVectored(size, part),
            19 => Self::WriteAt(size, offset),
            20 => Self::WriteAllAt(size, offset),
            21..=23 => {
                let by = place as i64 - 5_000;
                Self::Seek([SeekFrom::Start(offset), SeekFrom::End(by), SeekFrom::Current(by)][dice.roll(3)])
            }
            24 => Self::SeekRelative(place as i64 - 5_000),
            25 => Self::Rewind,
            26 => Self::SetLen(offset),
            27 => Self::Len,
            28 => [Self::SyncAll, Self::SyncData][dice.roll(2)],
            _ => Self::Again,
        }
    }
}

/// What a call told: the value or the error, and the bytes by their sum.
fn told<T: Debug>(result: &io::Result<T>, bytes: &[u8]) -> String {
    let sum = bytes.iter().fold(bytes.len() as u64, |sum, byte| sum.wrapping_mul(31).wrapping_add(u64::from(*byte)));
    match result {
        Ok(value) => format!("{value:?} {sum:x}"),
        // An offset that no file has is refused here before the kernel does it: the kind is the same.
        Err(error) if error.kind() == io::ErrorKind::InvalidInput => "InvalidInput".to_owned(),
        Err(error) => format!("{error:?}"),
    }
}

/// `len` bytes from `salt` on: text, but for one in eight.
fn bytes(len: usize, salt: u8) -> Vec<u8> {
    let text = (0..len).map(|i| b'a' + ((i ^ i >> 7) as u8).wrapping_add(salt) % 26);
    if salt.is_multiple_of(8) { text.map(|byte| byte | 0x80).collect() } else { text.collect() }
}

/// As many pieces as said, and an empty one.
fn pieces(len: usize, count: usize, salt: u8) -> Vec<Vec<u8>> {
    let mut pieces: Vec<Vec<u8>> = bytes(len, salt).chunks(len.div_ceil(count).max(1)).map(<[u8]>::to_vec).collect();
    pieces.insert(pieces.len() / 2, Vec::new());
    pieces
}

/// What is there before a call that appends.
const BEFORE: &str = "before";

fn std_step(file: &mut std::fs::File, step: Step, salt: u8) -> String {
    /// The bytes that count after a read into all of `buf`.
    fn came(result: io::Result<usize>, buf: &[u8]) -> String {
        let n = *result.as_ref().unwrap_or(&0); // UNWRAP: does not panic. After an error nothing came.
        told(&result, &buf[..n])
    }
    /// The bytes of a buffer that was to be filled. After an error what is in it is not told.
    fn full(result: io::Result<()>, buf: &[u8]) -> String {
        let whole = if result.is_ok() { buf } else { &[] };
        told(&result, whole)
    }
    match step {
        Step::Read(size) => {
            let mut buf = vec![0; size];
            came(file.read(&mut buf), &buf)
        }
        Step::ReadExact(size) => {
            let mut buf = vec![0; size];
            full(file.read_exact(&mut buf), &buf)
        }
        Step::ReadVectored(size, count) => {
            let mut bufs = pieces(size, count, salt);
            let result = file.read_vectored(&mut bufs.iter_mut().map(|buf| IoSliceMut::new(buf)).collect::<Vec<_>>());
            came(result, &bufs.concat())
        }
        Step::ReadToEnd => {
            let mut buf = BEFORE.as_bytes().to_vec();
            told(&file.read_to_end(&mut buf), &buf)
        }
        Step::ReadToString => {
            let mut text = BEFORE.to_owned();
            told(&file.read_to_string(&mut text), text.as_bytes())
        }
        Step::ReadAt(size, offset) => {
            let mut buf = vec![0; size];
            came(file.read_at(&mut buf, offset), &buf)
        }
        Step::ReadExactAt(size, offset) => {
            let mut buf = vec![0; size];
            full(file.read_exact_at(&mut buf, offset), &buf)
        }
        Step::Write(size) => told(&file.write(&bytes(size, salt)), b""),
        Step::WriteAll(size) => told(&file.write_all(&bytes(size, salt)), b""),
        Step::WriteVectored(size, count) => {
            let bufs = pieces(size, count, salt);
            told(&file.write_vectored(&bufs.iter().map(|buf| IoSlice::new(buf)).collect::<Vec<_>>()), b"")
        }
        Step::WriteAt(size, offset) => told(&file.write_at(&bytes(size, salt), offset), b""),
        Step::WriteAllAt(size, offset) => told(&file.write_all_at(&bytes(size, salt), offset), b""),
        Step::Seek(to) => told(&file.seek(to), b""),
        Step::SeekRelative(by) => told(&file.seek_relative(by), b""),
        Step::Rewind => told(&file.rewind(), b""),
        Step::SetLen(len) => told(&file.set_len(len), b""),
        Step::Len => told(&file.metadata().map(|metadata| metadata.len()), b""),
        Step::SyncAll => told(&file.sync_all(), b""),
        Step::SyncData => told(&file.sync_data(), b""),
        Step::Again => told(&file.try_clone().map(|other| *file = other), b""),
    }
}

async fn our_step(file: &mut File, step: Step, salt: u8) -> Test<String> {
    // What is in a buffer before it is read into must not matter.
    let room = |size: usize| vec![b'?'; size].into_slice_mut(..size);
    Ok(match step {
        Step::Read(size) => {
            let (result, buf) = file.read(room(size)?).await;
            told(&result, if result.is_ok() { buf.into_inner() } else { Vec::new() }.as_slice())
        }
        Step::ReadExact(size) => {
            let (result, buf) = file.read_exact(room(size)?).await;
            told(&result, if result.is_ok() { buf.into_inner() } else { Vec::new() }.as_slice())
        }
        Step::ReadVectored(size, count) => {
            let (result, bufs) = file.read_vectored(pieces(size, count, salt)).await;
            told(&result, &if result.is_ok() { bufs.concat() } else { Vec::new() })
        }
        Step::ReadToEnd => {
            let (result, buf) = file.read_to_end(BEFORE.as_bytes().to_vec()).await;
            told(&result, &buf)
        }
        Step::ReadToString => {
            let (result, text) = file.read_to_string(BEFORE.to_owned()).await;
            told(&result, text.as_bytes())
        }
        Step::ReadAt(size, offset) => {
            let (result, buf) = file.read_at(room(size)?, offset).await;
            told(&result, if result.is_ok() { buf.into_inner() } else { Vec::new() }.as_slice())
        }
        Step::ReadExactAt(size, offset) => {
            let (result, buf) = file.read_exact_at(room(size)?, offset).await;
            told(&result, if result.is_ok() { buf.into_inner() } else { Vec::new() }.as_slice())
        }
        Step::Write(size) => told(&file.write(bytes(size, salt)).await.0, b""),
        Step::WriteAll(size) => told(&file.write_all(bytes(size, salt)).await.0, b""),
        Step::WriteVectored(size, count) => told(&file.write_vectored(pieces(size, count, salt)).await.0, b""),
        Step::WriteAt(size, offset) => told(&file.write_at(bytes(size, salt), offset).await.0, b""),
        Step::WriteAllAt(size, offset) => told(&file.write_all_at(bytes(size, salt), offset).await.0, b""),
        Step::Seek(to) => told(&file.seek(to), b""),
        Step::SeekRelative(by) => told(&file.seek_relative(by), b""),
        Step::Rewind => told(&file.rewind(), b""),
        Step::SetLen(len) => told(&file.set_len(len).await, b""),
        Step::Len => told(&file.metadata().await.map(|metadata| metadata.len()), b""),
        Step::SyncAll => told(&file.sync_all().await, b""),
        Step::SyncData => told(&file.sync_data().await, b""),
        Step::Again => told(&file.try_clone().map(|other| *file = other), b""),
    })
}

/// A file to read, to write, for both, and for both with all writes at the end.
const MODES: [[bool; 3]; 4] = [[true, false, false], [false, true, false], [true, true, false], [true, false, true]];

async fn compare(ring: &Handle, seed: u64, paths: [&Path; 2]) -> Test {
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let [read, write, append] = MODES[[0, 1, 2, 2, 2, 3][dice.roll(6)]];
    for path in paths {
        std::fs::write(path, bytes(6_000, 1 + seed as u8 % 3))?;
    }
    let mut std = std::fs::OpenOptions::new().read(read).write(write).append(append).open(paths[0])?;
    let mut ours = OpenOptions::new().read(read).write(write).append(append).open(ring, paths[1]).await?;
    let mut steps = Vec::new();
    for _ in 0..30 {
        let (step, salt) = (Step::any(&mut dice), dice.roll(256) as u8);
        steps.push(step);
        let (expected, got) = (std_step(&mut std, step, salt), our_step(&mut ours, step, salt).await?);
        assert_eq!(got, expected, "FILE_FIRST={seed}, ours on the left: {steps:?}");
        assert_eq!(ours.stream_position()?, std.stream_position()?, "the position, FILE_FIRST={seed}: {steps:?}");
    }
    assert!(std::fs::read(paths[0])? == std::fs::read(paths[1])?, "the content, FILE_FIRST={seed}: {steps:?}");
    Ok(())
}

/// A number from the environment.
fn number(name: &str, otherwise: u64) -> u64 {
    // UNWRAP: does not panic. Without the variable it is the usual number.
    std::env::var(name).ok().and_then(|text| text.parse().ok()).unwrap_or(otherwise)
}

/// Two files for one thread, gone with the value.
struct Files([PathBuf; 2]);

impl Files {
    fn new(name: &str) -> Self {
        Self(["std", "ours"].map(|whose| std::env::temp_dir().join(format!("gatotkaca-as-std-file-{}-{name}-{whose}", std::process::id()))))
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        for path in &self.0 {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn on(name: &str, settings: GkRingBuilder) -> Test {
    let (files, ring) = (Files::new(name), Scheduler::build(&settings.entries(8), ())?);
    let first = number("FILE_FIRST", 0);
    for seed in first..first + number("FILE_SEEDS", 250) {
        block_on(&ring, compare(&ring, seed, [&files.0[0], &files.0[1]]))?;
    }
    Ok(())
}

#[test]
fn random_calls_tell_the_same() -> Test {
    on("usual", GkRingBuilder::new())
}

#[test]
fn random_calls_tell_the_same_with_small_chunks() -> Test {
    on("small", GkRingBuilder::new().file_chunk(333))
}

#[test]
fn random_calls_tell_the_same_with_immediate_work() -> Test {
    on("immediate", GkRingBuilder::new().task_run(TaskRun::Immediate))
}

#[test]
fn random_calls_tell_the_same_with_a_thread_of_the_kernel() -> Test {
    on("polled", GkRingBuilder::new().sq_poll(SqPoll::On { idle: Duration::from_millis(1) }))
}
