//! Each advanced feature in small, through the public interface only: the hooks are wide enough for the crates to come
//! (docs/QA.md Q3).
#![cfg(not(miri))] // io_uring is a system call miri does not know.

mod common;

use std::{
    cell::Cell,
    fs::File,
    io::{self, Read as _, Write as _},
    net::{TcpListener, TcpStream},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    rc::Rc,
    time::Duration,
};

use common::*;
use gatotkaca_iouring_contracts::{
    builder::GkRingBuilder,
    completion::{Completion, Completions, Ends},
};
use gatotkaca_iouring_core::ring::{Handle, Operation, SharedFd};
use gatotkaca_iouring_scheduler::Scheduler;
use io_uring::{
    cqueue, opcode,
    squeue::{Entry, Flags},
    types::{Fd, Timespec},
};

#[test]
fn multishot_accept() -> Test {
    on_ring(|ring| {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let entry = opcode::AcceptMulti::new(Fd(listener.as_raw_fd())).build();
        let owner = Log::new(listener);
        // SAFETY: the owner holds the listener; a multishot operation has one last completion.
        let token = unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }?;
        let clients: Vec<_> = (0..3).map(|_| TcpStream::connect(address)).collect::<Result<_, _>>()?;
        owner.wait(ring, 3)?;
        for (completion, mut client) in owner.seen.take().into_iter().zip(clients) {
            assert!(completion.more() && !completion.last);
            // SAFETY: the kernel just handed this descriptor out.
            let mut server = File::from(unsafe { OwnedFd::from_raw_fd(completion.res) });
            server.write_all(b"!")?;
            client.read_exact(&mut [0])?;
        }
        ring.cancel(token)?;
        owner.wait(ring, 1)?;
        assert_eq!(owner.seen(), [(0, -libc::ECANCELED, true)]);
        assert_eq!(Rc::strong_count(&owner), 1, "the ring let go");
        ring.cancel(token)?; // names nothing any more
        ring.submit()?;
        Ok(())
    })
}

#[test]
fn zero_copy_send_in_two_steps() -> Test {
    on_ring(|ring| {
        let (mut client, server) = tcp_pair()?;
        let data = vec![9u8; 4096].into_boxed_slice();
        let entry = opcode::SendZc::new(Fd(server.as_raw_fd()), data.as_ptr(), data.len() as u32).build();
        let owner = Log::new((server, data));
        // SAFETY: the owner holds the socket and the bytes; the notification is the last completion.
        unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }?;
        owner.wait(ring, 1)?;
        assert_eq!(owner.seen()[0], (0, 4096, false));
        client.read_exact(&mut [0; 4096])?;
        owner.wait(ring, 2)?;
        let notification = owner.seen.borrow()[1];
        assert!(notification.last && cqueue::notif(notification.flags));
        Ok(())
    })
}

/// The same as an ordinary operation, which ends when the buffer is free again.
struct SendZc(SharedFd, Box<[u8]>);

// SAFETY: the bytes are on the heap, and the value holds the socket.
unsafe impl Operation for SendZc {
    type Output = (io::Result<u32>, Box<[u8]>);

    fn entry(&mut self) -> Entry {
        opcode::SendZc::new(Fd(self.0.as_raw_fd()), self.1.as_ptr(), self.1.len() as u32).build()
    }

    fn complete(self, result: io::Result<u32>, _flags: u32) -> Self::Output {
        (result, self.1)
    }
}

#[test]
fn p8_zero_copy_send_as_an_operation_returns_the_first_result() -> Test {
    on_ring(|ring| {
        let (mut client, server) = tcp_pair()?;
        let op = ring.start(SendZc(SharedFd::new(server), vec![3; 100].into_boxed_slice()));
        // The notification comes once the peer has the data.
        let reader = std::thread::spawn(move || client.read_exact(&mut [0; 100]));
        let (result, data) = block_on(ring, op);
        assert_eq!((result?, data.len()), (100, 100));
        join(reader)??;
        Ok(())
    })
}

#[test]
fn link_timeout() -> Test {
    on_ring(|ring| {
        let (reader, writer) = pipe()?;
        let (mut buf, time) = (Box::new([0u8; 4]), Box::new(Timespec::new().nsec(20_000_000)));
        let read = opcode::Read::new(Fd(reader.as_raw_fd()), buf.as_mut_ptr(), 4).build().flags(Flags::IO_LINK);
        let timeout = opcode::LinkTimeout::new(&*time).build();
        let owner = Log::new((reader, writer, buf, time));
        // SAFETY: the owner holds the file, the buffer and the time; each entry has one completion.
        unsafe { ring.start_entries([read, timeout], Ends::Each, owner.clone()) }?;
        owner.wait(ring, 2)?;
        let mut seen = owner.seen();
        assert_eq!((seen[0].2, seen[1].2), (false, true));
        seen.sort();
        assert_eq!((seen[0].1, seen[1].1), (-libc::ECANCELED, -libc::ETIME));
        Ok(())
    })
}

#[test]
fn a_quiet_chain_completes_once() -> Test {
    on_ring(|ring| {
        let quiet = Flags::IO_LINK | Flags::SKIP_SUCCESS;
        let nop = || opcode::Nop::new().build();
        let good = Log::new(());
        // SAFETY: no pointers and no files; only the last entry of the chain, or the first that fails, completes.
        unsafe { ring.start_entries([nop().flags(quiet), nop().flags(quiet), nop()], Ends::Once, good.clone()) }?;
        good.wait(ring, 1)?;
        let bad_close = opcode::Close::new(Fd(-1)).build().flags(quiet);
        let bad = Log::new(());
        // SAFETY: as above.
        unsafe { ring.start_entries([nop().flags(quiet), bad_close, nop()], Ends::Once, bad.clone()) }?;
        bad.wait(ring, 1)?;
        ring.park_timeout(Duration::from_millis(20))?;
        assert_eq!((good.seen(), bad.seen()), (vec![(2, 0, true)], vec![(1, -libc::EBADF, true)]));
        Ok(())
    })
}

#[test]
fn p14_completions_come_in_order_and_a_chain_is_never_split() -> Test {
    // As many chains at once as there are slots, and few enough completions fit that the kernel has to hold some back.
    let ring = Scheduler::build(&GkRingBuilder::new().entries(4).completions(8).timer_slot(false), ())?;
    for _ in 0..6 {
        // The queue holds four: most chains find it partly full. Split over two submits, a chain would lose its link, and
        // what follows the failure would succeed.
        let owners: Vec<_> = (0..8)
            .map(|_| {
                let owner = Log::new(());
                let nop = opcode::Nop::new().build();
                let fails = opcode::Close::new(Fd(-1)).build().flags(Flags::IO_LINK);
                // SAFETY: no pointers and no files; each entry has one completion.
                unsafe { ring.start_entries([fails, nop.clone().flags(Flags::IO_LINK), nop], Ends::Each, owner.clone()) }?;
                Ok(owner)
            })
            .collect::<io::Result<_>>()?;
        for owner in owners {
            owner.wait(&ring, 3)?;
            assert_eq!(owner.seen(), [(0, -libc::EBADF, false), (1, -libc::ECANCELED, false), (2, -libc::ECANCELED, true)]);
        }
    }
    Ok(())
}

#[test]
fn entries_that_do_not_fit_are_refused_and_the_owner_is_let_go() -> Test {
    on_ring(|ring| {
        let owner = Log::new(());
        let entries = [(); 9].map(|()| opcode::Nop::new().build());
        // SAFETY: no pointers and no files; each entry has one completion.
        let refused = unsafe { ring.start_entries(entries, Ends::Each, owner.clone()) };
        assert_eq!((kind(refused), Rc::strong_count(&owner)), (Some(io::ErrorKind::InvalidInput), 1));
        Ok(())
    })
}

/// An owner that uses the ring while it is dropped.
struct UsesRing(Handle, Rc<Cell<u32>>);

impl Completions for UsesRing {
    fn completed(&self, _completion: Completion) {}
}

impl Drop for UsesRing {
    fn drop(&mut self) {
        drop(self.0.start(Nop));
        self.1.set(self.1.get() + 1);
    }
}

#[test]
fn a_refused_owner_can_use_the_ring_while_it_is_dropped() -> Test {
    let settings = GkRingBuilder::new;
    let dropped = Rc::new(Cell::new(0));
    let (limited, full) = (settings().entries(1).completions(1), settings().entries(1).full_queue_submits(0));
    // `inbox`: whether an inbox is refused too, which needs no room in the queue.
    for (settings, close, inbox) in [(limited, false, true), (full, false, false), (settings(), true, true)] {
        let ring = Scheduler::build(&settings, ())?;
        let handle = (*ring).clone();
        let first = ring.start(Nop);
        if close {
            drop(ring);
        }
        dropped.set(0);
        // SAFETY: no pointers and no files; the entry has one completion.
        let refused =
            unsafe { handle.start_entries([opcode::Nop::new().build()], Ends::Each, Rc::new(UsesRing(handle.clone(), dropped.clone()))) };
        assert!(refused.is_err());
        assert_eq!(dropped.get(), 1);
        if inbox {
            assert!(handle.open_inbox(Rc::new(UsesRing(handle.clone(), dropped.clone()))).is_err());
            assert_eq!(dropped.get(), 2);
        }
        drop(first);
    }
    Ok(())
}

#[test]
fn a_message_from_another_ring() -> Test {
    on_ring(|ring| {
        let (here, there) = (ring, Scheduler::new(8)?);
        let owner = Log::new(());
        let inbox = here.open_inbox(owner.clone())?;
        let message = || there.start(Message { ring: here.as_raw_fd(), user_data: inbox.user_data() });
        block_on(&there, message())?;
        block_on(&there, message())?;
        owner.wait(here, 2)?;
        assert_eq!(owner.seen(), [(0, 42, false), (0, 42, false)]);
        here.close_inbox(inbox);
        assert_eq!(Rc::strong_count(&owner), 1);
        block_on(&there, message())?;
        here.park_timeout(Duration::from_millis(20))?;
        assert_eq!(owner.seen().len(), 2, "a closed inbox hears nothing");
        Ok(())
    })
}

#[test]
fn cached_readiness() -> Test {
    on_ring(|ring| {
        let (reader, mut writer) = pipe()?;
        let entry = opcode::PollAdd::new(Fd(reader.as_raw_fd()), libc::POLLIN as u32).multi(true).build();
        let owner = Log::new(reader);
        // SAFETY: the owner holds the file; one last completion.
        let token = unsafe { ring.start_entries([entry], Ends::Each, owner.clone()) }?;
        for count in 1..=2 {
            writer.write_all(b"x")?;
            owner.wait(ring, count)?;
        }
        assert!(owner.seen().iter().all(|&(_, events, last)| events & libc::POLLIN as i32 != 0 && !last));
        ring.cancel(token)?;
        owner.wait(ring, 3)?;
        assert!(owner.seen()[2].2);
        Ok(())
    })
}
