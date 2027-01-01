//! Each hook of `advanced` against the real kernel. The hooks without a guard are in `hooks.rs`.
#![cfg(not(miri))] // io_uring is a system call miri does not know.
#![cfg_attr(not(kernel = "6.17"), allow(unused, reason = "an older kernel has fewer hooks, which need less"))]

mod common;

use std::{
    alloc::{Layout, alloc_zeroed, dealloc},
    fs::File,
    io::{self, ErrorKind, Read as _, Write as _},
    net::{TcpListener, TcpStream, UdpSocket},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    ptr::{self, NonNull},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering::SeqCst},
    },
    time::{Duration, Instant},
};

use common::*;
use gatotkaca_iouring_contracts::{
    builder::{IoPoll, SqPoll, TaskRun},
    completion::{Completion, Ends},
    target::Target,
};
use gatotkaca_iouring_core::{advanced::*, net::Address, ring::Handle};
use gatotkaca_iouring_scheduler::{GkRingBuilder, Scheduler};
use io_uring::{
    cqueue, opcode,
    squeue::Entry,
    types::{BufRingEntry, DestinationSlot, Fd, RecvMsgOut, Timespec},
};

fn file(file: &impl AsRawFd) -> Target {
    Target::Fd(file.as_raw_fd())
}

/// Start `entries`, each with a last completion of its own, and wait for `count` completions.
///
/// # Safety
/// As for `start_entries`. `data` is kept until the last completion.
unsafe fn run<T: 'static, const N: usize>(ring: &Scheduler, entries: [Entry; N], count: usize, data: T) -> io::Result<Rc<Log<T>>> {
    let owner = Log::new(data);
    // SAFETY: the caller's promise.
    unsafe { ring.start_entries(entries, Ends::Each, owner.clone()) }?;
    owner.wait(ring, count)?;
    Ok(owner)
}

/// The result of one entry with one completion, which uses only what outlives this call.
///
/// # Safety
/// As for `start_entries`.
unsafe fn one(ring: &Scheduler, entry: Entry) -> io::Result<u32> {
    // SAFETY: the caller's promise.
    let owner = unsafe { run(ring, [entry], 1, ()) }?;
    let completion = owner.seen.borrow()[0];
    assert!(completion.last);
    completion.result()
}

fn nop() -> Entry {
    opcode::Nop::new().build()
}

#[test]
#[cfg(kernel = "5.17")]
fn chains_stop_at_a_failure_and_a_quiet_one_completes_once() -> Test {
    on_ring(|ring| {
        let fails = || opcode::Close::new(Fd(-1)).build();
        // SAFETY: no pointers and no files; each entry completes, or as told only one.
        unsafe {
            let chained = run(ring, chain([nop(), fails(), nop()]), 3, ())?;
            assert_eq!(chained.seen(), [(0, 0, false), (1, -libc::EBADF, false), (2, -libc::ECANCELED, true)]);
            for (entries, seen) in [(quiet_chain([nop(), nop()]), (1, 0, true)), (quiet_chain([fails(), nop()]), (0, -libc::EBADF, true))] {
                let owner = Log::new(());
                ring.start_entries(entries, Ends::Once, owner.clone())?;
                owner.wait(ring, 1)?;
                ring.park_timeout(Duration::from_millis(5))?;
                assert_eq!(owner.seen(), [seen]);
            }
        }
        Ok(())
    })
}

#[test]
#[cfg(kernel = "5.5")]
fn a_time_limit_ends_an_entry() -> Test {
    on_ring(|ring| {
        let (reader, writer) = pipe()?;
        let (mut buf, limit) = (Box::new([0u8; 4]), Box::new(Timespec::new().nsec(10_000_000)));
        let read = opcode::Read::new(Fd(reader.as_raw_fd()), buf.as_mut_ptr(), 4).build();
        // SAFETY: the owner holds the pipe, the buffer and the limit.
        let owner = unsafe { run(ring, with_timeout(read, &*limit), 2, (reader, writer, buf, limit)) }?;
        let mut seen: Vec<_> = owner.seen().iter().map(|&(entry, res, _)| (entry, res)).collect();
        seen.sort();
        assert_eq!(seen, [(0, -libc::ECANCELED), (1, -libc::ETIME)]);
        Ok(())
    })
}

#[test]
#[cfg(kernel = "5.19")]
fn a_poll_stays_armed_until_all_on_its_file_is_cancelled() -> Test {
    on_ring(|ring| {
        let (reader, mut writer) = pipe()?;
        let (target, owner) = (file(&reader), Log::new(reader));
        // SAFETY: the owner holds the pipe, and an entry with many completions has one last one.
        unsafe { ring.start_entries([poll_multi(target, libc::POLLIN as u32)], Ends::Each, owner.clone()) }?;
        for count in 1..=2 {
            writer.write_all(b"x")?;
            owner.wait(ring, count)?;
        }
        assert!(owner.seen().iter().all(|&(_, events, last)| events & libc::POLLIN as i32 != 0 && !last));
        // SAFETY: no pointers; the owner still holds the pipe.
        assert_eq!(unsafe { one(ring, cancel_file(target)) }?, 1);
        owner.wait(ring, 3)?;
        assert_eq!(owner.seen()[2], (0, -libc::ECANCELED, true));
        Ok(())
    })
}

#[test]
#[cfg(kernel = "5.19")]
fn one_accept_takes_many_connections() -> Test {
    on_ring(|ring| {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let (address, target) = (listener.local_addr()?, file(&listener));
        let owner = Log::new(listener);
        // SAFETY: the owner holds the listener, and an entry with many completions has one last one.
        let token = unsafe { ring.start_entries([accept_multi(ring, target, 0)], Ends::Each, owner.clone()) }?;
        let _clients = [TcpStream::connect(address)?, TcpStream::connect(address)?];
        owner.wait(ring, 2)?;
        for completion in owner.seen.take() {
            // SAFETY: the kernel just handed this descriptor out.
            let socket = unsafe { OwnedFd::from_raw_fd(completion.result()? as i32) };
            // SAFETY: only reads the flags.
            assert_eq!(unsafe { libc::fcntl(socket.as_raw_fd(), libc::F_GETFD) }, libc::FD_CLOEXEC);
            assert!(!completion.last);
        }
        ring.cancel(token)?;
        Ok(owner.wait(ring, 1)?)
    })
}

/// A group of buffers in small: as much as a crate on top has to do.
#[cfg(kernel = "6.12")]
struct Group<'a> {
    ring: &'a Handle,
    memory: BufRingMemory,
    entries: *mut BufRingEntry,
    buffers: Vec<u8>,
    each: usize,
}

#[cfg(kernel = "6.12")]
impl<'a> Group<'a> {
    const ID: u16 = 3;
    const PAGE: Layout = match Layout::from_size_align(4096, 4096) {
        Ok(layout) => layout,
        Err(_) => panic!("a page"),
    };

    /// Four buffers of `each` bytes, all free.
    fn new(ring: &'a Handle, own: bool, usage: BufRingUse, each: usize) -> Test<Self> {
        let memory = if own {
            // SAFETY: the layout has a size.
            let page = NonNull::new(unsafe { alloc_zeroed(Self::PAGE) }).ok_or_else(|| Failure::missing("memory"))?;
            BufRingMemory::Own(page.cast())
        } else {
            BufRingMemory::Kernel
        };
        // SAFETY: a page has room for four entries; both it and the buffers go after the group is unregistered.
        unsafe { register_buf_ring(ring, Self::ID, 4, memory, usage) }?;
        let entries = match memory {
            BufRingMemory::Own(page) => page.as_ptr(),
            BufRingMemory::Kernel => {
                let (access, how, fd) = (libc::PROT_READ | libc::PROT_WRITE, libc::MAP_SHARED, ring.as_raw_fd());
                // SAFETY: a new mapping, of the page the kernel just made.
                let page = unsafe { libc::mmap(ptr::null_mut(), 4096, access, how, fd, buf_ring_offset(Self::ID)) };
                assert_ne!(page, libc::MAP_FAILED, "{}", io::Error::last_os_error());
                page.cast()
            }
        };
        let mut buffers = vec![0; 4 * each];
        for number in 0..4 {
            // SAFETY: the entry and the buffer lie within what was made for four.
            unsafe {
                let entry = &mut *entries.add(number);
                entry.set_addr(buffers.as_mut_ptr().add(number * each).expose_provenance() as u64);
                entry.set_len(each as u32);
                entry.set_bid(number as u16);
            }
        }
        // SAFETY: the ring is registered and its four entries are filled in.
        unsafe { BufRingEntry::publish_tail(entries, 4) };
        Ok(Self { ring, memory, entries, buffers, each })
    }

    /// `len` bytes from the start of the buffer that `flags` name.
    fn bytes(&self, flags: u32, len: usize) -> Test<Vec<u8>> {
        let number: usize = cqueue::buffer_select(flags).ok_or_else(|| Failure::missing("a buffer"))?.into();
        // SAFETY: the kernel wrote there, and is done with it.
        Ok((0..len).map(|i| unsafe { self.buffers.as_ptr().add(number * self.each + i).read_volatile() }).collect())
    }

    /// Goes without `drop`, so that a failed test only leaks.
    fn end(self) -> io::Result<()> {
        unregister_buf_ring(self.ring, Self::ID)?;
        match self.memory {
            // SAFETY: made in `new`, and the kernel does not use it any more.
            BufRingMemory::Own(page) => unsafe { dealloc(page.as_ptr().cast(), Self::PAGE) },
            // SAFETY: mapped in `new`.
            BufRingMemory::Kernel => assert_eq!(unsafe { libc::munmap(self.entries.cast(), 4096) }, 0),
        }
        Ok(())
    }
}

#[test]
#[cfg(kernel = "6.12")]
fn one_receive_fills_buffers_that_the_kernel_picks() -> Test {
    on_ring(|ring| {
        for (own, usage) in [(true, BufRingUse::Whole), (false, BufRingUse::Whole), (true, BufRingUse::Pieces), (false, BufRingUse::Pieces)]
        {
            let group = Group::new(ring, own, usage, 64)?;
            let (mut client, server) = tcp_pair()?;
            let entry = recv_multi(file(&server), Group::ID, 0);
            let owner = Log::new(server);
            // SAFETY: the owner holds the socket, and the group outlives the last completion.
            unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }?;
            client.write_all(b"abc")?;
            owner.wait(ring, 1)?;
            client.write_all(b"defg")?;
            owner.wait(ring, 2)?;
            drop(client);
            owner.wait(ring, 3)?;
            assert_eq!(owner.seen(), [(0, 3, false), (0, 4, false), (0, 0, true)]);
            let flags: Vec<_> = owner.seen.borrow().iter().map(|completion| completion.flags).collect();
            if usage == BufRingUse::Pieces {
                assert!(cqueue::buffer_more(flags[0]) && cqueue::buffer_more(flags[1]));
                assert_eq!(cqueue::buffer_select(flags[0]), cqueue::buffer_select(flags[1]));
                assert_eq!(group.bytes(flags[0], 7)?, b"abcdefg");
            } else {
                assert!(!cqueue::buffer_more(flags[0]));
                assert_eq!((group.bytes(flags[0], 3)?, group.bytes(flags[1], 4)?), (b"abc".to_vec(), b"defg".to_vec()));
            }
            group.end()?;
        }
        Ok(())
    })
}

#[test]
#[cfg(kernel = "6.12")]
fn one_receive_brings_messages_with_their_addresses_and_an_empty_one_ends_it() -> Test {
    on_ring(|ring| {
        let group = Group::new(ring, true, BufRingUse::Whole, 64)?;
        let (from, to) = (UdpSocket::bind("127.0.0.1:0")?, UdpSocket::bind("127.0.0.1:0")?);
        // SAFETY: integers and pointers, for which zero is a value.
        let mut header: libc::msghdr = unsafe { std::mem::zeroed() };
        header.msg_namelen = 28;
        let header = Box::new(header);
        let entry = recv_msg_multi(file(&to), &*header, Group::ID, 0);
        let owner = Log::new(());
        // SAFETY: the socket, the header and the group outlive the last completion, for which this waits.
        unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }?;
        // The second is longer than the room of 64 - 16 - 28 bytes.
        for (count, text) in [(1, &b"abc"[..]), (2, &[7; 30]), (3, b"")] {
            from.send_to(text, to.local_addr()?)?;
            owner.wait(ring, count)?;
            let completion = owner.seen.borrow()[count - 1];
            let len = text.len().min(20);
            assert_eq!((completion.res as usize, completion.last), (44 + len, text.is_empty()));
            let bytes = group.bytes(completion.flags, 44 + len)?;
            let Ok(message) = RecvMsgOut::parse(&bytes, &header) else { panic!("it has its head") };
            assert_eq!((message.payload_data(), message.is_payload_truncated()), (&text[..len], len < text.len()));
            let Address::Ip(address) = Address::from_bytes(message.name_data()) else { panic!("it has an address") };
            assert_eq!(address, from.local_addr()?);
        }
        assert!(matches!(Address::from_bytes(&[]), Address::Other(0)));
        group.end()?;
        Ok(())
    })
}

#[test]
#[cfg(kernel = "6.12")]
fn one_read_of_a_pipe_fills_buffers_and_a_file_on_a_disk_refuses_it() -> Test {
    on_ring(|ring| {
        let group = Group::new(ring, true, BufRingUse::Whole, 64)?;
        let (reader, mut writer) = pipe()?;
        let entry = read_multi(file(&reader), Group::ID);
        let owner = Log::new(reader);
        // SAFETY: the owner holds the pipe, and the group outlives the last completion.
        unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }?;
        for (count, text) in [(1, b"abc"), (2, b"def")] {
            writer.write_all(text)?;
            owner.wait(ring, count)?;
            let flags = owner.seen.borrow()[count - 1].flags;
            assert_eq!(group.bytes(flags, 3)?, text);
        }
        drop(writer);
        owner.wait(ring, 3)?;
        assert_eq!(owner.seen(), [(0, 3, false), (0, 3, false), (0, 0, true)]);
        let regular = File::open("Cargo.toml")?;
        // SAFETY: the file and the group outlive the only completion.
        assert_eq!(errno(unsafe { one(ring, read_multi(file(&regular), Group::ID)) }), Some(libc::EBADFD));
        Ok(group.end()?)
    })
}

#[test]
#[cfg(kernel = "6.12")]
fn a_bundle_fills_several_buffers_at_once() -> Test {
    on_ring(|ring| {
        for multi in [false, true] {
            let group = Group::new(ring, true, BufRingUse::Whole, 4)?;
            let (mut client, server) = tcp_pair()?;
            client.write_all(b"0123456789")?;
            drop(client);
            let entry = if multi { recv_multi_bundle(file(&server), Group::ID, 0) } else { recv_bundle(file(&server), Group::ID, 0) };
            // SAFETY: the owner holds the socket, and the group outlives the last completion.
            let owner = unsafe { run(ring, [entry], 1, server) }?;
            // How many buffers it fills at once is up to the kernel.
            let first = owner.seen.borrow()[0];
            assert!(first.res > 4 && first.last != multi, "{first:?}");
            while !owner.seen.borrow().last().is_some_and(|completion| completion.last) {
                owner.wait(ring, owner.seen.borrow().len() + 1)?;
            }
            let all: i32 = owner.seen().iter().map(|&(_, res, _)| res).sum();
            assert!(!multi || all == 10);
            assert_eq!(group.bytes(first.flags, all as usize)?, b"0123456789"[..all as usize], "in buffers that follow each other");
            group.end()?;
        }
        Ok(())
    })
}

#[test]
#[cfg(kernel = "6.17")]
fn every_way_to_send_brings_the_bytes() -> Test {
    on_ring(|ring| {
        register_buffers(ring, 2)?;
        let (mut client, server) = tcp_pair()?;
        let mut data = b"hello world".to_vec();
        // SAFETY: the bytes stay until the table is unregistered below.
        unsafe { set_buffer(ring, 1, data.as_mut_ptr(), data.len()) }?;
        let (bytes, len) = (data.as_ptr(), data.len() as u32);
        let piece = |from: usize, len| libc::iovec { iov_base: bytes.wrapping_add(from).cast_mut().cast(), iov_len: len };
        let mut pieces = [piece(0, 6), piece(6, 5)];
        // SAFETY: integers and pointers, for which zero is a value.
        let mut message: libc::msghdr = unsafe { std::mem::zeroed() };
        (message.msg_iov, message.msg_iovlen) = (pieces.as_mut_ptr(), pieces.len());
        let socket = file(&server);
        for (entry, zero_copy) in [
            (send_zc(ring, socket, bytes, len, 0), true),
            (send_zc_fixed(ring, socket, 1, bytes, len, 0), true),
            (send_msg_zc(ring, socket, &message, 0), true),
            (send_msg_zc_fixed(ring, socket, 1, &message, 0), true),
            (send_vectored(ring, socket, pieces.as_ptr(), 2, 0), false),
        ] {
            let owner = Log::new(());
            // SAFETY: all that the entry names outlives its last completion, for which this waits.
            unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }?;
            owner.wait(ring, 1)?;
            assert_eq!(owner.seen()[0], (0, 11, !zero_copy));
            let mut got = [0; 11];
            client.read_exact(&mut got)?;
            assert_eq!(&got, b"hello world");
            if zero_copy {
                owner.wait(ring, 2)?;
                let [sent, freed] = [owner.seen.borrow()[0], owner.seen.borrow()[1]];
                assert!(freed.last && was_copied(&freed) && !was_copied(&sent), "the loopback device copies");
            }
        }
        Ok(unregister_buffers(ring)?)
    })
}

#[test]
#[cfg(kernel = "5.19")]
fn a_registered_buffer_is_read_into_and_written_from_until_it_is_cleared() -> Test {
    on_ring(|ring| {
        let (mut reader, writer) = pipe()?;
        let zero = File::open("/dev/zero")?;
        let mut memory = vec![7u8; 4096];
        let start = memory.as_mut_ptr();
        register_buffers(ring, 4)?;
        assert_eq!(errno(register_buffers(ring, 4)), Some(libc::EBUSY), "one table");
        // SAFETY: the memory and the files outlive the entries, which are waited for, and the table.
        unsafe {
            set_buffer(ring, 2, start, 4096)?;
            assert_eq!(one(ring, read_fixed(file(&zero), 2, start.add(1), 2, 0))?, 2);
            assert_eq!(one(ring, write_fixed(file(&writer), 2, start, 4, u64::MAX))?, 4);
            let mut got = [1; 4];
            reader.read_exact(&mut got)?;
            assert_eq!(got, [7, 0, 0, 7]);
            assert_eq!(errno(one(ring, write_fixed(file(&writer), 1, start, 4, u64::MAX))), Some(libc::EFAULT), "an empty slot");
            clear_buffer(ring, 2)?;
            assert_eq!(errno(one(ring, write_fixed(file(&writer), 2, start, 4, u64::MAX))), Some(libc::EFAULT));
        }
        assert_eq!(errno(clear_buffer(ring, 4)), Some(libc::EINVAL), "behind the table");
        Ok(unregister_buffers(ring)?)
    })
}

#[test]
#[cfg(kernel = "6.0")]
fn files_are_opened_and_accepted_into_the_table() -> Test {
    on_ring(|ring| {
        register_files(ring, 4)?;
        let_kernel_pick(ring, 2, 2)?;
        let slot = |number| DestinationSlot::try_from_slot_target(number).map_err(|_| Failure::missing("the slot"));
        let mut byte = Box::new([1u8]);
        let mut read = |number| opcode::Read::new(io_uring::types::Fixed(number), byte.as_mut_ptr(), 1).build();
        let listener = TcpListener::bind("127.0.0.1:0")?;
        // SAFETY: the path, the byte and the listener outlive the entries, which are waited for.
        unsafe {
            assert_eq!(one(ring, open_direct(c"/dev/zero".as_ptr(), slot(0)?, libc::O_RDONLY, 0))?, 0);
            assert_eq!(one(ring, read(0))?, 1);
            assert_eq!(one(ring, close_direct(0))?, 0);
            assert_eq!(errno(one(ring, read(0))), Some(libc::EBADF));
            assert_eq!(set_files(ring, 0, &[File::open("/dev/zero")?.as_raw_fd()])?, 1);
            assert_eq!(one(ring, read(0))?, 1, "the table keeps the file open");
            assert_eq!(set_files(ring, 0, &[-1])?, 1);

            let mut client = TcpStream::connect(listener.local_addr()?)?;
            assert_eq!(one(ring, accept_direct(file(&listener), slot(1)?, 0))?, 0);
            client.write_all(b"x")?;
            assert_eq!(one(ring, read(1))?, 1);
        }
        assert_eq!(*byte, *b"x");
        let clients: Vec<_> = (0..3).map(|_| TcpStream::connect(listener.local_addr()?)).collect::<Result<_, _>>()?;
        // SAFETY: the owner holds the listener.
        let owner = unsafe { run(ring, [accept_multi_direct(file(&listener), 0)], 3, listener) }?;
        assert_eq!(owner.seen(), [(0, 2, false), (0, 3, false), (0, -libc::ENFILE, true)], "only what it may pick");
        drop(clients);
        Ok(unregister_files(ring)?)
    })
}

#[test]
#[cfg(kernel = "6.7")]
fn an_option_is_set_on_a_socket_without_a_descriptor() -> Test {
    on_ring(|ring| {
        let (_client, server) = tcp_pair()?;
        register_files(ring, 1)?;
        set_files(ring, 0, &[server.as_raw_fd()])?;
        assert!(!server.nodelay()?);
        let on: libc::c_int = 1;
        let entry = set_socket_option(Target::Fixed(0), libc::IPPROTO_TCP as u32, libc::TCP_NODELAY as u32, (&raw const on).cast(), 4);
        // SAFETY: the value outlives the entry, which is waited for.
        assert_eq!(unsafe { one(ring, entry) }?, 0);
        assert!(server.nodelay()?);
        Ok(unregister_files(ring)?)
    })
}

#[test]
#[cfg(kernel = "6.13")]
fn another_thread_and_another_ring_send_to_an_inbox() -> Test {
    on_ring(|ring| {
        let owner = Log::new(());
        let inbox = ring.open_inbox(owner.clone())?;
        let address = Arc::new(InboxAddress::new(ring, inbox)?);
        let from_there = address.clone();
        let thread = std::thread::spawn(move || {
            // Long enough for the ring to sleep.
            std::thread::sleep(Duration::from_millis(20));
            from_there.post(-5)
        });
        ring.park()?;
        join(thread)??;
        owner.wait(ring, 1)?;
        let there = Scheduler::new(4)?;
        // SAFETY: the address outlives the entry, which is waited for.
        assert_eq!(unsafe { one(&there, address.message(6)) }?, 0);
        owner.wait(ring, 2)?;
        assert_eq!(owner.seen(), [(0, -5, false), (0, 6, false)]);

        ring.close_inbox(inbox);
        assert_eq!(kind(InboxAddress::new(ring, inbox)), Some(ErrorKind::InvalidInput), "closed");
        address.post(7)?;
        ring.park_timeout(Duration::from_millis(5))?;
        assert_eq!(owner.seen().len(), 2);
        Ok(())
    })
}

#[test]
#[cfg(kernel = "6.13")]
fn only_an_open_inbox_has_an_address_and_it_outlives_the_ring() -> Test {
    let ring = Scheduler::new(4)?;
    let handle: Handle = (*ring).clone();
    let (reader, _writer) = pipe()?;
    let (target, owner) = (file(&reader), Log::new(reader));
    // SAFETY: the owner holds the pipe.
    let token = unsafe { ring.start_entries([poll_multi(target, libc::POLLIN as u32)], Ends::Each, owner.clone()) }?;
    assert_eq!(kind(InboxAddress::new(&ring, token)), Some(ErrorKind::InvalidInput), "a message would end the operation");
    let inbox = ring.open_inbox(Log::new(()))?;
    let address = InboxAddress::new(&ring, inbox)?;
    drop(ring);
    assert_eq!(kind(InboxAddress::new(&handle, inbox)), Some(ErrorKind::InvalidInput));
    // Whatever the kernel answers, it goes to the old ring, not to a file that got its number.
    let _ = address.post(1);
    Ok(())
}

#[test]
#[cfg(kernel = "6.7")]
fn a_futex_wakes_a_sleeping_ring() -> Test {
    on_ring(|ring| {
        let word = Arc::new(AtomicU32::new(0));
        let private = libc::FUTEX_PRIVATE_FLAG as u32;
        let owner = Log::new(word.clone());
        // SAFETY: the owner holds the word.
        unsafe { ring.start_entries([futex_wait(word.as_ptr(), 0, private)], Ends::Each, owner.clone()) }?;
        ring.submit()?;
        let there = word.clone();
        let thread = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            there.store(1, SeqCst);
            // SAFETY: the word lives as long as the thread.
            unsafe { libc::syscall(libc::SYS_futex, there.as_ptr(), libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG, 1) }
        });
        owner.wait(ring, 1)?;
        assert_eq!((join(thread)?, owner.seen()), (1, vec![(0, 0, true)]));
        // SAFETY: the word outlives the entry, which is waited for.
        assert_eq!(errno(unsafe { one(ring, futex_wait(word.as_ptr(), 0, private)) }), Some(libc::EAGAIN), "it is 1 by now");
        Ok(())
    })
}

#[test]
#[cfg(kernel = "5.15")]
fn the_limits_of_the_workers_are_set_and_told() -> Test {
    on_ring(|ring| {
        let before = max_workers(ring, 3, 5)?;
        assert_eq!(max_workers(ring, 0, 0)?, (3, 5));
        max_workers(ring, before.0, before.1)?;
        Ok(())
    })
}

#[test]
#[cfg(kernel = "5.18")]
fn a_registered_ring_works_as_before_and_gives_its_place_back() -> Test {
    /// How many a thread can have.
    const PLACES: usize = 16;
    // On a thread of its own, as the places are.
    join(std::thread::spawn(|| {
        for round in 0..2 {
            let settings = GkRingBuilder::new().entries(4).register_ring_fd(false);
            let rings: Vec<_> = (0..=PLACES).map(|_| Scheduler::build(&settings, ())).collect::<Result<_, _>>()?;
            let registered: Vec<_> = rings.iter().map(|ring| errno(register_ring_fd(ring))).collect();
            // Were those of the first round still taken, none would be left for the second.
            assert_eq!((&registered[..PLACES], registered[PLACES]), (&[None; PLACES][..], Some(libc::EBUSY)), "round {round}");
            for ring in &rings {
                assert_eq!(block_on(ring, ring.start(Nop))?, 0);
                // Registering goes through the same place.
                register_files(ring, 1)?;
            }
            let (first, last) = (&rings[0], &rings[PLACES]);
            assert_eq!(errno(register_ring_fd(first)), Some(libc::EEXIST));
            unregister_ring_fd(first)?;
            assert_eq!(errno(unregister_ring_fd(first)), Some(libc::EINVAL));
            register_ring_fd(last)?;
            for ring in [first, last] {
                assert_eq!(block_on(ring, ring.start(Nop))?, 0);
            }
        }
        Ok(())
    }))?
}

#[test]
#[cfg(kernel = "5.18")]
fn closing_a_registered_ring_closes_it_in_the_kernel() -> Test {
    // A pipe that only the table of the ring holds open ends when the kernel let go of the ring.
    let (mut reader, writer) = pipe()?;
    let ring = Scheduler::new(4)?;
    assert_eq!(errno(register_ring_fd(&ring)), Some(libc::EEXIST));
    register_files(&ring, 1)?;
    set_files(&ring, 0, &[writer.as_raw_fd()])?;
    drop((writer, ring));
    let ended = std::thread::spawn(move || reader.read(&mut [0]));
    for _ in 0..500 {
        if ended.is_finished() {
            assert_eq!(join(ended)??, 0);
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    Err(Failure::missing("the end of the pipe"))
}

/// A thread of the kernel that sleeps soon, and one that does not while a test runs.
#[cfg(kernel = "5.13")]
const IDLE: [Duration; 2] = [Duration::from_millis(1), Duration::from_secs(1)];

#[test]
#[cfg(kernel = "5.19")]
fn a_thread_of_the_kernel_takes_the_entries() -> Test {
    for idle in IDLE {
        let ring = Scheduler::build(&GkRingBuilder::new().entries(4).sq_poll(SqPoll::On { idle }), ())?;
        assert_eq!(errno(register_ring_fd(&ring)), Some(libc::EEXIST));
        for round in 0..3 {
            // Many more than the queue holds: starting them waits for the thread.
            let nops: Vec<_> = (0..500).map(|_| ring.start(Nop)).collect();
            block_on(&ring, async {
                for nop in nops {
                    assert_eq!(nop.await?, 0, "round {round}");
                }
                Test::Ok(())
            })?;
            // So long that the thread with the short time sleeps.
            std::thread::sleep(Duration::from_millis(5));
        }
        // What the ring is asked for from this thread, and a wait with a limit.
        register_files(&ring, 1)?;
        let start = std::time::Instant::now();
        ring.park_timeout(Duration::from_millis(20))?;
        assert!(start.elapsed() >= Duration::from_millis(20));
        // An operation in flight is cancelled and ended when the ring goes.
        let mut hour = ring.start(Hour::new());
        assert!(poll_once(&mut hour).is_pending());
        drop(ring);
        let std::task::Poll::Ready(ended) = poll_once(&mut hour) else { panic!("not ended") };
        assert_eq!(errno(ended), Some(libc::ECANCELED));
    }
    Ok(())
}

#[test]
#[cfg(kernel = "5.17")]
fn groups_find_room_while_a_thread_of_the_kernel_works() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(4).completions(4096).sq_poll(SqPoll::On { idle: IDLE[1] }), ())?;
    // Groups of three in a queue of four: there is often room for one or two, which is not enough.
    let owner = Log::new(());
    for _ in 0..1000 {
        // SAFETY: no pointers and no files; each entry completes.
        unsafe { ring.start_entries(chain([nop(), nop(), nop()]), Ends::Each, owner.clone()) }?;
    }
    owner.wait(&ring, 3000)?;
    // The links of several chains are worked on side by side, but none broke.
    let count = |number| owner.seen().iter().filter(|&&(entry, res, _)| (entry, res) == (number, 0)).count();
    assert_eq!([count(0), count(1), count(2)], [1000; 3], "{:?}", owner.seen().iter().find(|seen| seen.1 != 0));
    Ok(())
}

#[test]
#[cfg(kernel = "5.13")]
fn starting_takes_no_system_call_while_the_thread_of_the_kernel_is_awake() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().sq_poll(SqPoll::On { idle: Duration::from_secs(5) }), ())?;
    let mut nop = ring.start(Nop);
    // Nothing here enters the kernel for the ring: the completion comes all the same.
    for _ in 0..1000 {
        if ring.with_submitter(|_| ()).is_ok() && poll_once(&mut nop).is_ready() {
            return Ok(());
        }
        std::thread::sleep(Duration::from_millis(1));
        // Only takes what is there: the queue is empty as soon as the thread took the entry.
        ring.submit()?;
    }
    Err(Failure::missing("the completion"))
}

#[test]
#[cfg(kernel = "5.13")]
fn the_thread_of_the_kernel_stays_on_its_core() -> Test {
    // One that this thread may use.
    // SAFETY: only asks for a number.
    let cpu = unsafe { libc::sched_getcpu() } as u32;
    let pinned = |cpu| Scheduler::build(&GkRingBuilder::new().sq_poll(SqPoll::Pinned { idle: IDLE[0], cpu }), ());
    let ring = pinned(cpu)?;
    assert_eq!(block_on(&ring, ring.start(Nop))?, 0);
    assert_eq!(errno(pinned(1 << 20)), Some(libc::EINVAL));
    Ok(())
}

/// Memory that begins at a page, as `O_DIRECT` wants it.
#[repr(align(4096))]
struct Page([u8; 4096]);

#[test]
#[cfg(kernel = "6.13")]
fn a_ring_that_asks_the_device_reads_files_and_refuses_the_rest() -> Test {
    use std::os::unix::fs::OpenOptionsExt;
    let path = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("io_poll-{}", std::process::id()));
    std::fs::write(&path, [7; 4096])?;
    let file = std::fs::OpenOptions::new().read(true).custom_flags(libc::O_DIRECT).open(&path);
    std::fs::remove_file(&path)?;
    let file = Rc::new(file?);
    for (io_poll, sq_poll) in [(IoPoll::Spin, SqPoll::Off), (IoPoll::Hybrid, SqPoll::Off), (IoPoll::Spin, SqPoll::On { idle: IDLE[0] })] {
        let ring = Scheduler::build(&GkRingBuilder::new().io_poll(io_poll).sq_poll(sq_poll), ())?;
        assert_eq!(block_on(&ring, ring.start(Nop))?, 0);
        // `submit` alone has to look for the completion too: a loop that is busy never parks.
        for park in [true, false] {
            let mut page = Box::new(Page([0; 4096]));
            let read = opcode::Read::new(Fd(file.as_raw_fd()), page.0.as_mut_ptr(), 4096).build();
            let owner = Log::new((page, file.clone()));
            // SAFETY: the owner holds the page and the file.
            unsafe { ring.start_entries([read], Ends::Each, owner.clone()) }?;
            let start = std::time::Instant::now();
            while owner.seen().is_empty() {
                assert!(start.elapsed() < Duration::from_secs(10), "{io_poll:?} {sq_poll:?}: no answer");
                if park { ring.park()? } else { ring.submit()? }
            }
            // Without queues for it, the device refuses.
            assert!(matches!(owner.seen()[..], [(0, 4096, true)] | [(0, RES_NOT_SUPPORTED, true)]), "{:?}", owner.seen());
        }
        assert_eq!(errno(block_on(&ring, ring.start(Hour::new()))), Some(libc::EINVAL));
        // A close that the ring cannot do happens all the same.
        let (mut reader, writer) = pipe()?;
        let Ok(close) = gatotkaca_iouring_core::ring::SharedFd::new(writer).close(&ring) else { panic!("it has one handle") };
        block_on(&ring, close)?;
        assert_eq!(reader.read(&mut [0])?, 0);
    }
    Ok(())
}

/// What a read ends with on a device that cannot be asked.
const RES_NOT_SUPPORTED: i32 = -libc::EOPNOTSUPP;

#[test]
#[cfg(kernel = "6.4")]
fn an_alarm_goes_off_again_and_again_until_it_is_set_to_another_time() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().entries(4).completions(8).timer_slot(false), ())?;
    let owner = Log::new(());
    let alarm = Alarm::new(&ring, owner.clone())?;
    let slots = || {
        let open: Vec<_> = std::iter::from_fn(|| ring.open_inbox(Log::new(())).ok()).collect();
        let count = open.len();
        open.into_iter().for_each(|inbox| ring.close_inbox(inbox));
        count
    };
    assert_eq!(slots(), 7, "it has a slot before it is set");
    let millis = Duration::from_millis;
    let start = Instant::now();
    // Set twice before the kernel hears of it: the last one counts.
    alarm.set(millis(3_600_000))?;
    alarm.set(millis(5))?;
    owner.wait(&ring, 3)?;
    assert!(start.elapsed() >= millis(15), "{:?}", start.elapsed());
    assert!(owner.seen.borrow().iter().all(|completion| completion.res == -libc::ETIME && completion.more()));
    // Quiet: as long as there is.
    alarm.set(Duration::MAX)?;
    ring.park_timeout(millis(10))?;
    owner.seen.take();
    ring.park_timeout(millis(30))?;
    assert_eq!((owner.seen().len(), slots()), (0, 7), "a change says nothing, and takes nothing");
    let start = Instant::now();
    alarm.set(millis(5))?;
    owner.wait(&ring, 1)?;
    assert!(start.elapsed() >= millis(5));
    // The shutdown has nothing to wait for.
    let start = Instant::now();
    drop(ring);
    assert!(start.elapsed() < millis(500));
    assert_eq!(kind(alarm.set(millis(5))), Some(ErrorKind::NotConnected));
    Ok(())
}

#[test]
#[cfg(kernel = "6.4")]
fn an_alarm_that_was_ended_says_so_and_can_be_set_again() -> Test {
    on_ring(|ring| {
        let owner = Log::new(());
        let alarm = Alarm::new(ring, owner.clone())?;
        alarm.set(Duration::from_secs(3600))?;
        let all = opcode::AsyncCancel2::new(io_uring::types::CancelBuilder::any().all()).build();
        // SAFETY: no pointers and no files.
        unsafe { one(ring, all) }?;
        owner.wait(ring, 1)?;
        let ended = owner.seen.take();
        assert_eq!((ended.len(), ended[0].res, ended[0].more()), (1, -libc::ECANCELED, false));
        alarm.set(Duration::from_millis(5))?;
        owner.wait(ring, 2)?;
        alarm.set(Duration::MAX)?;
        Ok(())
    })
}

#[test]
#[cfg(kernel = "6.4")]
fn an_alarm_that_goes_off_while_it_is_changed_tells_only_that() -> Test {
    // Work of the kernel waits until it is entered: it went off, and does not know yet when to do so next. So the change finds nothing.
    let ring = Scheduler::build(&GkRingBuilder::new().task_run(TaskRun::Deferred), ())?;
    let owner = Log::new(());
    let alarm = Alarm::new(&ring, owner.clone())?;
    let millis = Duration::from_millis;
    alarm.set(millis(5))?;
    ring.submit()?;
    std::thread::sleep(millis(10));
    alarm.set(Duration::MAX)?;
    owner.wait(&ring, 2)?;
    let went_off = |completion: &Completion| completion.res == -libc::ETIME && completion.more();
    assert!(owner.seen.borrow().iter().all(went_off), "{:?}", owner.seen());
    // It is still the only one, and can be changed.
    alarm.set(Duration::MAX)?;
    ring.park_timeout(millis(10))?;
    owner.seen.take();
    ring.park_timeout(millis(20))?;
    assert_eq!(owner.seen(), []);
    Ok(())
}

#[test]
#[cfg(kernel = "6.4")]
fn no_alarm_where_the_kernel_reads_at_any_time() -> Test {
    let ring = Scheduler::build(&GkRingBuilder::new().sq_poll(SqPoll::On { idle: Duration::from_millis(1) }), ())?;
    assert_eq!(kind(Alarm::new(&ring, Log::new(()))), Some(ErrorKind::InvalidInput));
    Ok(())
}
