# GOTCHAS

## This repository

| Symptom | Cause | The invariant that prevents it |
|---|---|---|
| Parking panics with "RefCell already borrowed" when `Extension::wait` uses the ring. | The hook was called as an argument of a method on `core.borrow_mut()`, and the receiver is borrowed first. | The answer of a hook goes into a `let` before the state is borrowed. |
| A close that the ring could not take reports success when `close(2)` failed. | The fallback dropped the `OwnedFd`, which discards the error. | `Close::rejected` calls `close(2)` itself and returns its result. |
| After 2^24 uses of one slot, a late message to a closed inbox completed the operation that ran there, whose buffer could then be freed while the kernel used it. | The generation had 24 bits and wrapped. | An id is never used twice: slot and generation have 56 bits together, and the slot is retired at the end (QA.md Q18). |
| With a refused group of entries, the ring panicked with "already borrowed" while its owner was dropped. Found by a test, never released. | `fill(core.queue(entries)?)`: a call moves the function first, so the `?` dropped it, with the owner in it, before the borrow of the core ended. | What holds a value of a caller is not moved before everything that can fail is done: `let vacant = ...?;` on its own line in `Shared::start_with_room`. |
| `park_timeout(Duration::MAX)` returned at once, so a loop around it span. | The kernel counts the seconds of a timeout with a sign, and takes 2^63 or more for a time that is over (run on Linux 7.0). | `Core::sleep` gives the kernel no timeout if the seconds do not fit an `i64` (`a_timeout_without_an_end_waits_for_the_completion`). |
| `the_queue_sizes_are_those_asked_for` failed once in a while with `ENOMEM`, with 26 GB of memory available. | It builds the largest ring, whose submission queue is 2 MiB. Linux 7.0 wants that in one piece: `io_region_allocate_pages` tries once, and its second way asks `alloc_pages_bulk` for single pages, which returns only one when memory is counted for a cgroup. So `ENOMEM` means that no free piece was large enough at that moment. Seen again with 333 such rings open; 280 open at once, and 2500 later, were no problem. | A test does not depend on a large ring being built: `ENOMEM` is accepted there, and only there. Tests share one ring (`on_ring`) instead of building their own. |
| On a ring with `IoPoll`, `SharedFd::close` would end with `EINVAL` and leave the file open for good. Found by a test, never released. | The kernel refuses every close on such a ring, and `Close::finish` takes any error but `ECANCELED` for that of a descriptor that is gone. | `SharedFd::close` does not give the close to such a ring: `Close::rejected` calls `close(2)`. |
| A registered descriptor of the ring is forgotten at once, and the ring stays open in the kernel after it was closed. | `io-uring` notes the registration in the `Submitter`, and `IoUring::submitter` makes a new one for each call. | The ring has one `Submitter` (`Uring`), which takes the registration back in `drop`. |
| A shutdown noticed a completion only after its pause was over. By reading, the user's finding. | After the kernel had refused a submit, the scheduler paused with `thread::sleep`, which no completion ends. | Every pause is a wait on the ring: `Ring::wait`. `just check` refuses `thread::sleep` in every library (QA.md Q38). |
| With `SqPoll` a receive ended with `ENOBUFS` right after the ring was built, though its extension had made buffers. Seen in a test once in many runs. | The buffers were written but not published yet: that was left to the first enter, and the thread of the kernel takes entries without one. | `Scheduler::build` publishes after `attached` (`Extension::publish`). |
| A test of `SqPoll` hung about once in a hundred runs: it waited for four completions after two of its four operations had been refused. | The thread of the kernel posts the completions of the entries it took before it moves the head of the queue (seen in `fdinfo`, Linux 7.0). So all answers can be there while the queue is still full. | Completions say nothing about room. The scheduler asks for that (`Ring::room`) and waits until it is there; without a scheduler, look at what `start` answers. |

## Found in the source

Bugs and surprises in `monoio-gatotkaca-zc`. Decision: `port as is`, `fix` or `drop` (empty: undecided). A bug ported as
is also gets a `bug-kept` row in [PARITY.md](PARITY.md) and a comment naming its id in the code.

G2, G3 and G4 were reproduced against the source on 2026-12-28 (Linux 7.0), G1 and G5 to G7 found by reading only.

| Id | Symptom | Cause | Where | Decision | Why, and who |
|---|---|---|---|---|---|
| G1 | A submit can spin for ever at full CPU. | `EAGAIN`/`EBUSY` is retried without a limit, also when reaping frees nothing. | `driver/uring/mod.rs` `submit` | fix | A clear bug (R5): the documentation says to wait for completions and try again. |
| G2 | After a panic in a task's waker, other tasks whose operations completed are never woken. | The collected wakers are dropped by the unwind. | `driver/uring/mod.rs` `run_deferred` | fix | A clear bug (R5). |
| G3 | A read into a buffer of exactly 4 GiB returns 0, which looks like the end of the file; larger ones transfer too little. | The length is cut to 32 bits (`as _`). | `driver/op/{read,write,recv,send}.rs` | fix | A clear bug (R5): the length is capped at `u32::MAX` instead, a short transfer. |
| G4 | A receive with `MsgFlags::TRUNC` shows memory that nobody wrote (4 old bytes of the buffer, in the run). On a message longer than the buffer, the length would be set past its end. | The kernel's count is taken as the number of bytes written, but with `MSG_TRUNC` it counts dropped bytes too. | `driver/op/recv.rs` `complete` | fix | Unsound through a safe call (R5): the buffer is cleared first and the length capped; the count stays the kernel's. |
| G5 | Connecting to an abstract Unix name of the full 107 bytes is refused. | The check for a path that needs an end mark is used for abstract names too. | `net/unix/socket_addr.rs` `socket_addr` | fix | `unix(7)` allows it (R5). |
| G6 | After a short read into a `BytesMut` that held more, old bytes follow the new ones. | Its `set_init` only ever makes the buffer longer; that of `Vec` sets the length. | `buf/io_buf.rs` `IoBufMut for BytesMut` | fix | A quirk (R5): all buffers obey one rule here. |
| G7 | The kernel is given a pointer that may only be used for the initialized bytes. No failure was seen. | `BytesMut::as_mut_ptr` is that of a slice as long as the buffer, not of its whole capacity. | as G6, `write_ptr` | fix | Undefined behaviour by Rust's rules (R5). |
