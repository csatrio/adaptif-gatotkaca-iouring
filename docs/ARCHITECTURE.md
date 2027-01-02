# Architecture

A workspace of library crates for Linux 6.13 or newer:

| Crate | Holds | Depends on |
|---|---|---|
| `crates/gatotkaca-iouring-contracts` | the interfaces between the crates | nothing |
| `crates/gatotkaca-iouring-core` | the ring, its hooks, and the features `fs` and `net` | `gatotkaca-iouring-contracts`, `io-uring`, `libc`, `adaptif-gatotkaca-timers` |
| `crates/gatotkaca-iouring-scheduler` | when the ring is driven, the queue of what completions leave to do, and the `timers` module (`sleep`, `timeout`, `GlobalTimer`) | `gatotkaca-iouring-contracts`, `gatotkaca-iouring-core`, `adaptif-gatotkaca-timers`, `libc` |
| `crates/gatotkaca-iouring-streams` | the sockets of the standard library, files and sockets as streams of chunks in `BytesMut`, and `Bytes` and `BytesMut` as buffers (`ring_bytes`, all that is built without the feature `io`) | `gatotkaca-iouring-contracts`, `bytes`; with `io`: `gatotkaca-iouring-core`, `gatotkaca-iouring-scheduler`, `io-uring`, `libc` |
| `adaptif-gatotkaca-iouring` (root, `src/`) | the one library for users: each crate above as a module behind a Cargo feature (Q60) | each of the above and `io-uring`, all optional |

Users depend on the last one alone. Its `src/lib.rs` holds every gate, one `cfg` for each module, and no code but `with_target!`; the READMEs are doctests through the structs of `src/readme.rs`. A feature names the
features whose modules its interface uses, so that each builds alone: `ring` (with `advanced` and the re-exported `io_uring`), `fs`, `net`, `scheduler`,
`bytes` (with the re-exported `bytes`), `timers`, `streams`, `contracts`. All are on by default.

The tests of the core use the scheduler to drive the ring; the core itself never does. One thread owns a ring and drives it;
there is no executor and no global state. Only a `GlobalTimer`, for who makes one, has a thread.

| File | Holds |
|---|---|
| `gatotkaca-iouring-contracts/src/buf/` | `IoBuf`, `IoBufMut`: buffers an operation can own; `Slice`, a part of one, and `OutOfRange`, which hands the buffer back when there is no such part; `BufResult`, a result with its buffer. Their parameter `By` lets another crate implement them for `bytes` and the like, as `ring_bytes` of `gatotkaca-iouring-streams` does |
| `gatotkaca-iouring-contracts/src/target/` | `AsTarget`, `Target`: how an operation names its file |
| `gatotkaca-iouring-contracts/src/completion/` | `Completion`, `Completions`, `Ends` |
| `gatotkaca-iouring-contracts/src/work/` | `Work`, what a completion leaves to do; `WorkQueue`, where the ring puts it, asks for room and lets operations wait for a slot; `Reaped`, what taking one completion brought; `Steps`, what makes room; `Wait` |
| `gatotkaca-iouring-contracts/src/errors/` | `RingError`: every error the crates make themselves, and the `io::Error` it becomes |
| `gatotkaca-iouring-contracts/src/builder/` | `GkRingBuilder`: every setting with its default; `TaskRun`, `SqPoll`, `IoPoll` |
| `gatotkaca-iouring-contracts/src/socket/` | `SocketOptions`: options of sockets and the call that sets them. `options.rs` the list, `general.rs`, `ip.rs`, `tcp.rs`, `udp.rs` and `unix.rs` a table each, `value.rs` how values are written, `sys.rs` the call |
| `gatotkaca-iouring-core/src/ring/handle.rs` | `Handle`: starts operations, cancels, opens and closes inboxes |
| `gatotkaca-iouring-core/src/ring/driver.rs` | `Ring`: builds, enters the kernel, reaps and closes when told |
| `gatotkaca-iouring-core/src/ring/shared.rs` | `Shared`, `Core`: the state a handle and its ring share, the queue of work, and the `Steps` a scheduler calls |
| `gatotkaca-iouring-core/src/ring/op.rs` | `Operation`, the trait of every one-entry operation; `Op`, its future |
| `gatotkaca-iouring-core/src/ring/aside.rs` | an operation whose result nobody waits for at the moment (`Op::set_aside`) |
| `gatotkaca-iouring-core/src/ring/slots.rs` | the table of what is in flight and its state machine: no I/O, no foreign code, raw pointers, runs under miri; `Token` |
| `gatotkaca-iouring-core/src/ring/uring.rs` | the ring of `io-uring` with its one `Submitter`, which knows the registered descriptor |
| `gatotkaca-iouring-core/src/ring/timer.rs` | `RingTimer`, a timer of a ring as who waits sees it: `Timers` for `Handle` |
| `gatotkaca-iouring-core/src/ring/fd.rs` | `with_target!`; `SharedFd` and its close |
| `gatotkaca-iouring-core/src/entry.rs` | helpers for entries of `fs`, `net` and `advanced`: `with_safety`, `send_flags`, `entry_len`, and the pieces of vectored transfers |
| `gatotkaca-iouring-core/src/advanced/` | the hooks for advanced features, each there only if the kernel has it: `entries.rs` the ready-made entries, `register.rs` what is registered, `address.rs` messages to an inbox, `alarm.rs` a timer that stays |
| `gatotkaca-iouring-core/build.rs` | sets `cfg(kernel = "...")` for each version that brought a feature, up to that of the kernel |
| `gatotkaca-iouring-core/src/fs.rs` | feature `fs`: open, read, write, fsync, ftruncate, statx |
| `gatotkaca-iouring-core/src/net.rs` | feature `net`: recv, send, accept, connect; `Address` |
| `gatotkaca-iouring-scheduler/src/lib.rs` | the crate index and documentation; re-exports `Scheduler`, `Extension`, `Round`, `Entered` and the builder types |
| `gatotkaca-iouring-scheduler/src/scheduler.rs` | `Scheduler`: build, submit, park, deliver, and its rounds |
| `gatotkaca-iouring-scheduler/src/pending.rs` | `Pending`: what the ring hands on (the queue of work, the line, the offers, the cancels, the timers) |
| `gatotkaca-iouring-scheduler/src/submit.rs` | `submit_all`, `wait_for_room`: trying a submit again and waiting for room |
| `gatotkaca-iouring-scheduler/src/shutdown.rs` | `Closing`, `Farewell` and `Drop for Scheduler` |
| `gatotkaca-iouring-scheduler/src/line.rs` | the operations that wait for a slot |
| `gatotkaca-iouring-scheduler/src/idle.rs` | the multishot entries that can be stopped for them |
| `gatotkaca-iouring-scheduler/src/cancels.rs` | what the kernel did not find when it was to be cancelled |
| `gatotkaca-iouring-scheduler/src/timers/sleep.rs`, `timeout.rs` | `sleep`, `sleep_until`, `Sleep`; `timeout`, `timeout_at`, `Timeout`, for any `Timers` |
| `gatotkaca-iouring-scheduler/src/timers/mod.rs` | the public module `timers`: its index and documentation; `Deadline`, `Timers`, `TimerFuture`, `TimerError` and the re-exported `adaptif-gatotkaca-timers` |
| `gatotkaca-iouring-scheduler/src/timers/ring.rs` | the timers of the ring, and what the kernel is told of them |
| `gatotkaca-iouring-scheduler/src/timers/global.rs`, `poller.rs` | `GlobalTimer` and its thread; where that waits |
| `gatotkaca-iouring-scheduler/src/extension.rs` | `Extension`: code at fixed points of the scheduler; `Round`, what it is told of each |
| `gatotkaca-iouring-streams/src/file.rs` | `read_file`: a file with an end, one read after another |
| `gatotkaca-iouring-streams/src/fs/` | the file of the standard library: `file.rs` `File` and its methods, `lock.rs` `FileLock`, `options.rs` `OpenOptions`, `metadata.rs` `Metadata` and `FileType` |
| `gatotkaca-iouring-streams/src/whole.rs` | the loops of `read_exact` and `write_all`, for files and sockets |
| `gatotkaca-iouring-streams/src/pool.rs` | `Pool`, `Receiver`, `Messages`: one multishot entry for a socket, a pipe or a terminal |
| `gatotkaca-iouring-streams/src/net/` | the sockets of the standard library: `socket.rs` the shared socket, its modes and methods, `stop.rs` limits of time and waiting for room, `errors.rs` the errors, `message.rs` `MessageSocket` and IP addresses, `macros.rs` the methods every socket has; `make.rs` how they are made, bound and given their options, `tcp.rs`, `udp.rs`, `unix.rs`; `feed.rs` one multishot entry for a socket and the tasks that wait for it, `accept.rs` that for a listener |
| `gatotkaca-iouring-streams/src/room.rs` | `Room`: memory with room for one chunk and no more |
| `gatotkaca-iouring-streams/src/buffers.rs` | the memory of a pool: the ring the kernel picks from, the buffers, the stack of those that wait; runs under miri |
| `src/readme.rs` (root package) | the structs that make each README a doctest of the one library |

## The path of an operation

1. `Handle::start` asks the operation for its entry, finds a free slot, queues the entry with the id of that slot in its
   `user_data`, and then fills the slot, so nothing has to be taken back if the entry does not fit. If the queue is full, the
   core first asks `WorkQueue::make_room`, once; the scheduler submits and reaps, and the core queues the entry or refuses it.
2. `Scheduler::submit` or `Scheduler::park` decides whether to enter the kernel and how long to sleep, and tells the `Ring`.
3. `Scheduler::deliver` takes the completions one at a time (`Ring::reap_one`), as many as were there when it began. Each one changes
   its slot and may leave `Work`: a waker to wake, an owner to call, dropped data to discard.
4. It does that work at once, before it takes the next. The queue of what is to be done is that of the kernel (QA.md Q32).

   Only where work must not run, all completions are taken together (`Ring::reap`) and their work goes to the `WorkQueue`: when the
   kernel refuses a submit for want of room or memory, which can be while an operation is started, and when a piece of work panicked.
   What is in there is older than what the ring still has, so `deliver` does it first.
   Steps 2 to 4 are one round. An extension is told of it (`Round`) and may have another at once (`Extension::again`), as long as there
   is a reason to enter the kernel.
5. The woken future takes the result out of the slot, which frees it.

`fs` and `net` are operations like those of any other crate: they use only the public trait. So does `advanced`.

## The table of what is in flight

`Slots` is one raw array of slots of 40 bytes, made with the ring and never grown or moved (QA.md Q30). It has as many slots as the
completion queue has entries, so an ordinary operation always has room for its answer. A slot has its id, a one-byte state, what
that state holds (a `union`: a waker, an owner, dropped data, the next free slot), and beside it what lasts through several states:
the result and flags, whether there is a result yet, and what a cancel needs to know.

| State | Means | Next |
|---|---|---|
| `Free` | not in use; names the next free slot | `Started`, `Owned`, `Inbox` |
| `Started` | an operation in flight whose future was not polled yet | `Waiting`, `Done`, `Aside`, `Dropped` |
| `Waiting` | the same, with the waker of its task | `Done`, `Aside`, `Dropped` |
| `Done` | the last completion came; the future has not looked yet | `Free` |
| `Aside` | in flight, and nobody waits for it at the moment; holds the owner that has the operation | `Started`, `Free` |
| `Dropped` | in flight, but the future is gone; holds its data | `Free` |
| `Owned` | entries of `start_entries`, with their owner | `Free` |
| `Inbox` | an address for messages, with its owner | `Free` |

- An id has the number of the slot in its lowest bits, as many as the table needs, and the generation in the rest of 56. So
  `id & mask` is always a slot of the table, without a check of bounds, and one comparison with the whole id says whether it is the
  right one. A slot not in use has a bit in its id that is masked out of every `user_data`, so nothing names it.
- The free slots are a list of pointers through the table, the one used last first.
- The state is the proof of what the `union` holds. The comment at the top of `slots.rs` has the three facts all its `unsafe` rests
  on.

## When every slot is in use

The ring keeps no queue: what does not fit is for the scheduler (QA.md Q31).

- `Handle::start` finds no slot: the `Op` keeps the operation and its entry. When its future is first polled, the core gives the
  waker to `WorkQueue::wait_in_line`; the default refuses the operation with `OutOfMemory`.
- `Scheduler` keeps the line (`line.rs`). At the start of `park` and after each round of work it wakes as many as there are free slots
  (`Ring::free_slots`), the first of the line first. A woken task polls its operation, which then takes a slot.
- While anything waits, a new operation goes behind it. Otherwise tasks that always have more to do would take every slot that comes
  free. One flag (`Shared::line`) keeps that question away from a ring where nothing waits.
- Who is woken loses the place, so a task that does not come for its slot holds nobody up; the next call wakes the next one. One that
  comes too late goes to the end.
- `start_entries` and `open_inbox` cannot wait, as they answer at once. They take any free slot, and are refused if there is none.
- A multishot entry keeps its slot while nobody needs it. So its owner offers it (`Handle::offer_slot`, the trait `Idle`) when the last task that
  waited for it leaves, and the scheduler keeps the offers (`idle.rs`, QA.md Q51). If more operations wait than slots are free, it asks as many owners
  as slots are missing, less those that are stopping already. An owner looks for itself whether it is still idle, and has its entry cancelled or
  says no; then it offers again the next time. So an entry that is needed again and again is offered once, and costs a look at a flag for each call.
- `park` does not sleep in the round in which it asked: the cancel can have found no room in the queue, which limits the next sleep and not this
  one. While something is stopping, it sleeps for one completion, whatever `wait` says.
- An entry is not started while operations wait in line (`Handle::has_waiting`): the call goes on as an ordinary operation, behind them.
- A slot is in use until the future returned its result. A task that starts more operations than there are slots and waits for one of
  the last before it polls the first waits for ever.
- What goes on while its task does something else is set aside (`Op::set_aside`, `aside.rs`, QA.md Q55): the operation moves to an owner that the slot and
  the future share, and the last completion frees the slot, whether anybody asks or not. The result waits there. Polled again before that, it goes
  back to the future. With `WhileAside::MayStop` it also offers its slot as an idle multishot entry does. The streams of a `Pool` set an ordinary
  receive aside when their `next` is given up, and `read_file` the read ahead.

## Cancelling

Dropping an `Op`, `Handle::cancel` and the shutdown queue one cancel for each entry. The entry itself still has its last completion, and
until then its slot keeps what the kernel uses.

A cancel can miss: between two entries of a chain the kernel has nothing under the id, nor while a multishot timeout goes off. So each cancel
has the id in its `user_data`, with bit 63, and `Slots::complete` looks at the answer. `ENOENT` for something still in flight, and `EALREADY` for entries that can go on, is handed to the scheduler, as is
a cancel for a dropped operation that found no room (QA.md Q39). `cancels.rs` keeps these ids. The scheduler asks again at the next `submit`
or `park`, then every `cancel_retry`, and `park` sleeps no longer than until then. The core tells whether that target was missed before (`Missed`), so that
the pause is only for that one: another, and one that the kernel was not asked for at all, does not wait for it. An id stays with the scheduler until the
kernel is asked, also if a hook panics while room is made. `tests/storm.rs` does all of this at random. An id leaves the list only by
being asked for: nothing tells the scheduler that its target ended. So with a `cancel_retry` of `Duration::MAX`, which never asks a second time, one that was
missed again is not kept at all. `tests/memory.rs` counts the bytes that many cancels leave behind.

## Timers

Who waits for a time chooses who keeps the timer (QA.md Q46, Q47, Q62): the ring, through its `Handle`, or a `GlobalTimer`. Both are `Timers` of
the crate `adaptif-gatotkaca-timers`, and both keep their timers in its hierarchical wheel: six levels of 64 slots, where registering, moving and
taking back cost the same however many there are. A timer lies inside of the future that waits (`Sleep`, which has to be pinned), so nothing is
allocated for it. Times are counted in ticks (`timer_tick`), rounded up: a timer is late by up to a tick, and never early.

**Of a ring.** `Wakeups` in the scheduler holds a `TimerLocalWheel`, which takes no lock. `WorkQueue::timers` hands out a handle of it, as `&dyn Any`
because the contracts depend on nothing. It costs mostly no entry:

- `Wakeups` keeps `next`, before which nothing is due. A timer that is set for before all that the wheel told of wakes the waker of the wheel,
  which sets a flag: then the wheel is asked again. After each round one comparison says whether to look at the clock.
- A waker that panics does not keep the others from being woken: the panic goes on once they are.
- When `park` is about to sleep, the kernel has to know of the next timer. `Alarm` is one multishot timeout, whose completions go to an inbox: the
  inbox is the slot that is kept for it. It is moved (`TIMEOUT_UPDATE`, without a completion) only if it would go off too late. As most
  limits are taken back before they are due, that is seldom: once for each time that the kernel's timer runs out.
- The kernel counts from when it takes the entry. So it counts as told only once an enter left nothing in the queue; until then, and whenever an enter
  leaves something, the clock is looked at.
- A sleep that waits for several completions is limited instead, as the timer is only one.
- After it went off it would do so again after the same time, so it is set to the next one, or to a time that never comes.
- An inbox counts as nothing in flight: the shutdown does not wait for it. The kernel copies the time when the entry is submitted.
- If there is no such slot, or it is a matter of less than a tick, the sleep itself is limited. That is also the way out when the kernel refuses or
  ends its timer. With `SqPoll` there is none, because the kernel could read the time while it is written, and with
  `TaskRun::Immediate` and `Cooperative` neither, because it would add a completion each time it goes off while the thread is busy.
- When the scheduler goes, it stops the wheel: tasks that wait are woken and get `NotConnected`, also if something panics meanwhile. A timer whose
  time is over by then is over.

**Global.** A `TimerWheel` of the crate, whose lock is the only one, and a thread that owns it and drives it: `poll_timers`, then a sleep in
`epoll_pwait2`, which takes nanoseconds, until the time that told. The waker of the wheel writes to an `eventfd`, so that an earlier timer ends
the sleep. That is watched at the edge, so nobody has to read it: a sleep and a notification are one system call each. The kernel may end such a
wait a thousandth late (measured: 4 ms after 4 s), so a long one is done in two or three steps, each shorter by a factor of 256. A `GlobalTimer`
is no `TimerDrive`: a wheel keeps the waker of one driver, which is that of the thread.

## The hooks

| Hook | For |
|---|---|
| `Operation` | one entry, one result |
| `Handle::start_entries` with a `Completions` owner | multishot, zero-copy send in two steps, linked chains (also with `CQE_SKIP_SUCCESS`), link timeouts, readiness |
| `Handle::with_submitter`, `AsTarget` | registered buffers and files, buffer rings |
| `Handle::open_inbox` | messages from other rings; with `Handle::start_for_inbox` a slot that is kept for entries that come and go |
| `WorkQueue` and the methods of `Ring` | a scheduler |
| `Extension`, the type parameter of `Scheduler` | the settings before the ring is built, what is registered after, before entering, before and after sleeping, how to wait and how long, how to wake, what to publish before every enter, after each round and whether to have another, at shutdown and whether it is to wait |

`advanced` has the entries and registrations of these features ready-made (QA.md Q33); its documentation lists them with their
versions of Linux. What an entry points to is the caller's to keep, as `start_entries` says. An `InboxAddress` can be made only of an
open inbox: a message to any other token would end an operation that the kernel still works on. It holds a descriptor of the ring of
its own, because the number of a closed one is soon another file.

`gatotkaca-iouring-core/tests/advanced.rs` runs each of them. `gatotkaca-iouring-core/tests/hooks.rs` and `gatotkaca-iouring-scheduler/tests/extension.rs` build each of these features in small, and
`gatotkaca-iouring-core/tests/by_hand.rs` drives a ring without the scheduler.

## Streams

`gatotkaca-iouring-streams` hands out what the kernel wrote, in the `BytesMut` it wrote to (QA.md Q40). A chunk is lent until the next call, and its
memory is then used again; what the caller took out of it (`split`, `take`) stays with the caller, and new memory comes in its place.

- `read_file` alternates two buffers: one is lent while the next read runs. The kernel refuses a multishot read of such a file (`EBADFD`).
- `Pool` registers a group of buffers. `Receiver` starts one multishot entry, whose owner takes the buffer of each completion when the
  scheduler does its work, and queues it. The task takes chunks from there.
- Only a few buffers wait in the kernel (`pool_ready`), and one more each time it ran dry. The others are on a stack, so that the one used
  last comes back first; the kernel itself always takes the one that waited longest (QA.md Q41).
- An entry whose completions said 32 times that more is there is cancelled at the next one that does not, and another takes its place: the
  kernel could miss the end of a Unix stream otherwise (QA.md Q44).
- `Pool::recv_from` is a `Receiver` over `recvmsg` (QA.md Q49). The kernel puts the address of the sender before each message, in the same buffer:
  `Messages` reads it there and leaves only the message. An empty message ends the entry, but not the stream: the next one starts another.
- Without a free buffer (`ENOBUFS`) or a free slot, and always with `SqPoll`, a chunk is an ordinary read into memory of the stream. So a
  stream never waits for a chunk that another task holds.

## Sockets

`gatotkaca_iouring_streams::net` puts the sockets of the standard library on the ring (QA.md Q42). Each type is a counted pointer to the ring, the
socket of the standard library and what the kernel notes for it but does not look at for io_uring: the time limits and the non-blocking mode.
`try_clone` shares these, as the kernel does.

- What cannot wait is called on the socket of the standard library, but for `bind`, which has to set options between making and binding (QA.md Q54):
  `make.rs` takes the same steps as there. What can is an operation of `gatotkaca_iouring_core::net`.
- A time limit is a timer beside the operation (`within`). When it ends first, the operation is cancelled (`Op::cancel`) but still awaited:
  its own result counts, so a receive that was just done is not lost and a partial send tells its count. The timer is one of the ring's
  ("Timers"): it takes no slot, counts from the call, and also ends an operation that waits for a slot.
- What is taken over from the standard library brings its limits and its mode (`Socket::adopt`), a listener too: they hold for `accept`, and TCP
  hands them on to its connections.
- A write carries `MSG_WAITALL`: `write(2)` waits until all is taken, and a send of io_uring would not.
- In non-blocking mode a transfer carries `MSG_DONTWAIT`, and an accept is that of the standard library.
- A message is sent with `MSG_DONTWAIT` always. After `EAGAIN` the socket is polled for room and the send starts anew (QA.md Q43). For a
  peer that is not connected polling tells nothing, so every second time it pauses for `send_retry`.
- With `accept_multishot` (QA.md Q48) the connections of a `TcpListener` or `UnixListener` come from one multishot entry. It belongs to a `Feed`, which has a
  descriptor of its own and keeps what came until a task takes it. The descriptors of one listener share it (`Accepts`), and the last of them
  cancels it. Tasks stand in line, a connection wakes the first, and whoever leaves the line wakes the next if there is something to do. With
  `accept_ahead` connections waiting the entry is cancelled, and the next `accept` that finds none starts it again. If it cannot start, for want
  of a slot, each task does an ordinary accept, and the entry does not start before those are over.

- With `udp_recv_from_multishot` (QA.md Q50) the same `Feed` brings the messages of a `UdpSocket`. What differs is its `Source`: the entry, what a
  completion brings, and that an error is kept for the next receive. The messages lie in buffers of a `Group` as a `Pool` has one, which the UDP
  sockets of a ring share (`shared_buffers`), and are copied to the caller. Without a free buffer a receive is an ordinary one.

`tests/as_std.rs` runs the same scenarios on the sockets of the standard library and on these, and compares each step, on eight kinds of ring.

## Files

`gatotkaca_iouring_streams::fs::File` is the file of the standard library on the ring (QA.md Q66): a `Handle` and a `SharedFd`, and nothing else.

- What can wait is an operation of `gatotkaca_iouring_core::fs`. What io_uring has no operation for is called on a `std::fs::File` that is made of the
  same descriptor for that call and never closes it.
- The position is that of the kernel (offset -1), so that descriptors made by `try_clone`, and files opened with `append`, behave as there. The kernel
  writes it when an operation ends: two at once, or a dropped one that still runs, leave it where the last of them was.
- `read_to_end` reads a `file_chunk` at a time, so that a long file in the cache does not keep the ring from other tasks. Only when a first chunk was not
  enough it asks how much is left, and makes room once: a `statx` is always done by a worker of the kernel.
- `lock` is `flock` without waiting, and a timer of the ring between two tries (`lock_retry`). So no lock can be left behind by a future that is dropped.
- `FileLock` (QA.md Q67) is a lock of the open file (`F_OFD_SETLK`), which the kernel drops with the last descriptor of it. Each operation in flight holds the
  file, so the lock outlives a write whose future was dropped. Dropping the guard unlocks by hand only if nobody else has the file: for a program that is
  just being started and has a copy of the descriptor until its `exec`.
- A try opens the file, locks it and compares its inode with that of the path. Another one counts as held. `remove` is an operation that owns the guard: an unlink
  that came after the lock was gone would delete the file of the next.

`tests/as_std_file.rs` makes the same random calls on a file of the standard library and on one of these, and compares each result, the position and
the content.

## Settings

`GkRingBuilder` holds every value that is a choice (QA.md Q21); its fields document them. `Ring::build` reads the sizes,
`task_run`, `sq_poll`, `io_poll`, `register_ring_fd` and `submit_all`, and keeps the whole for `Handle::settings`. There
`fs` and `net` find the safety flags (Q22), and the `Scheduler` its `full_queue_submits`, `wait` and `shutdown_*` times. An `Extension` is
given the configured `wait` and may answer another, and before the ring is built all settings (`Extension::settings`, QA.md Q36):
`Handle::settings` has what came of it.

## Polling, and the descriptor of the ring

QA.md Q34, Q35. None needs anything of the tasks. The first two are off unless asked for, the third is on.

- `SqPoll`: a thread of the kernel takes the entries off the queue. `submit` then only wakes it if it sleeps, and does not say that the
  entries were taken. So a full queue is not empty after a submit: `Pending::make_room` waits for the thread, in the kernel
  (`Steps::wait_for_room`) while the queue is full, and by yielding while it has some room but not enough, of which the kernel does not
  tell. `park` does not enter the kernel if what it would wait for is there. The kernel refuses `task_run` beside it, so that is not used.
- `IoPoll`: the kernel looks for completions only when it is entered, so `Ring::needs_submit` always says yes. It does not look at the
  time limit of a wait, and returns at once if nothing is in flight. With `SqPoll` too, its thread looks, and both are as usual. The
  kernel refuses all but reads, writes, NOPs and messages: `SharedFd::close` is a `close(2)` there, and a cancel does nothing.
- `register_ring_fd`: `Ring::build` registers the descriptor, and goes on without if the thread has no place left. `io-uring` notes the registration in the `Submitter`, so the ring keeps one for its whole life
  (`Uring`). Closing the ring takes the registration back first: the kernel would keep the ring open for it until the thread ends.

## Speed

All on one pinned core, 32 operations per submit, Linux 7.0, 2026-12-28; each number is the median of its rounds.

- An extension left at its defaults costs nothing: 158.5 ns per NOP against 158.0 without one, 99.5 for the bare `io-uring`
  crate and 156.5 for the source (9 rounds of 640,000; the ranges of the first two overlap).
- The shared state and the file of a `SharedFd` are in an `Rc`. With an atomic count instead, a NOP and an empty read of
  `/dev/zero` (which also counts the file) took: `Rc` 166 and 457 ns, `GkRingArc` 169 and 459, `Arc` 170 and 468 (six
  alternating runs of 9 rounds of 320,000).
- The scheduler as a crate of its own, behind `WorkQueue`: a NOP that leaves a waker took 151 ns against 149 before, an empty
  read the same (439 against 445, the ranges overlap; six alternating runs).
- The settings, read from the ring instead of compiled in, and the limit in flight: the same NOP took 148 ns against 146 (six
  alternating runs of 9 rounds of 320,000).
- States instead of `Option`s in `Op` and the slot table (QA.md Q25): the NOP took 148 ns against 151 with `submit` and 150.5 against
  152.5 with `park` (medians of six alternating runs of 9 rounds of 320,000), and an `Op` is 8 bytes smaller.
- Retries in the scheduler, asked for through a trait (QA.md Q26), together with a ring without the index array: no change that
  shows, 148.5 against 149.4 ns with `submit` and 150.5 against 152.3 with `park` (medians of six alternating runs of 9 rounds of
  320,000; the ranges overlap). On the bare `io-uring` crate the array costs about 4 ns of 97 in groups of 32, and nothing one
  at a time.
- The table as described above, against one that moved a whole state at every step, checked an id in three steps and kept the free
  slots in a second `Vec`: a NOP took 129 ns against 147, and 438 instructions outside the kernel against 674 (`perf stat`). With
  1000 in flight at once 126 against 142, one at a time 376 against 386; entries with an owner 122 against 125, where the ranges
  overlap. The bare `io-uring` crate takes 92 (medians of five alternating runs of 9 rounds of 320,000). A cache line of its own
  for each slot (64 bytes) made no difference.
- The timers of `adaptif-gatotkaca-timers` (QA.md Q62) against the wheel before, 2027-01-01, one pinned core, medians of 9 rounds of 200,000 in
  three alternating runs: a NOP with `block_on` took 447 to 458 ns before and 448 to 454 after, and the same with a timer that waits; a limit of
  5 s that is started, polled once and dropped 52 to 53 ns against 51 to 53; that with a NOP 521 to 525 against 514 to 515. No change that shows.
  A `GlobalTimer` was not measured.
- Errors as constants (QA.md Q29): to refuse an operation because the ring is closed took 8 ns against 48, because too much is in
  flight 10 against 49; the instructions went from 651 to 99 and from 688 to 142. A full queue took 15 against 11, as the way to
  ask for room is out of line now. What succeeds is the same: a NOP 129 ns against 130, an owner 122 against 120, within noise
  (medians of three alternating runs of 9 rounds of 320,000).
- A table of raw slots of a fixed size, starting and polling inlined, and a line for what finds no slot (QA.md Q30, Q31), against the
  table in a `Vec` before: a NOP took 123 ns against 128 and 321 user instructions against 428, with 1000 in flight 119 against 125,
  an owner 113 against 121, dropped at once 644 against 657, one at a time 369 against 368, where the ranges overlap (medians of seven
  alternating runs of 9 rounds of 320,000; `io-uring` alone 92). To refuse one costs a little more: 17 ns against 14 for a full queue,
  9 against 8 for a closed ring. 1000 operations at once on a ring of 64 took 333 ns each, against 418 when all of them had a slot (three
  runs).
- Work done straight from the kernel's queue instead of through a `VecDeque` (QA.md Q32): a NOP took 116 ns against 123 and 270 user
  instructions against 321, with 1000 in flight 112 against 119, an owner 108 against 113, one at a time 366 against 372 (medians of
  seven, for the last of five, alternating runs of 9 rounds of 320,000). Dropped at once 639 against 643, where the ranges overlap. A
  raw array of a fixed size without any check in place of the `VecDeque` took 292 instructions, but no less time than before.
- The descriptor of the ring registered: one NOP at a time took 385 ns against 420, in groups of 32 the same 123, with one thread in
  the process or two. Keeping the `Submitter` for that costs nothing: 123 ns and 420 against 123 and 428 before (medians of five
  alternating runs of 9 rounds of 320,000, and of 100,000 one at a time).
- The same for a ring that is made, reads 4 KiB at a time from a file in memory and is dropped, 2026-12-29: 21.1 µs without the registration
  against 21.4 with it for no read, 29.1 and 30.7 for one, 41.7 and 41.8 for 10, 168 and 165 for 100, 1442 and 1413 for 1000 (medians of 41
  alternating rounds; the quartiles of the difference include zero in each). So for a short life it is only about the 16 places of a thread.
- `SqPoll`, with its thread on another core: a NOP took 220 ns against 123 in groups of 32, and 730 against 420 one at a time. NOPs are
  the worst case, as there is no work to move to the other core. With both threads on one core the same did not end within 20 s.
- The hooks of QA.md Q37 at their defaults: 116.2 ns against 118.5 with `submit` in groups of 32, 120.1 against 119.4 with `park`, one at
  a time 322 against 322 and 386 against 388 (medians of seven alternating runs of 9 rounds of 320,000, and of 100,000 one at a time);
  3 % fewer user instructions.
- Looking at the answers of cancels (QA.md Q39): a NOP took 115.9 ns against 116.2 in groups of 32, 330.6 against 329.7 one at a time,
  dropped at once 642 against 638, with an owner 109.5 against 106.4 (medians of nine alternating runs of 9 rounds of 320,000). As a fourth
  kind of `Work` it had cost every operation 5 ns.
- Streams (QA.md Q40, Q41), 32 Unix sockets, each with one message in a round, without the time of the writes: a message of 64 bytes took
  989 ns from a `Pool` against 1335 with `net::recv` into a `BytesMut`, 4 KiB 1589 against 1940, 16 KiB 2206 against 2513 (medians of nine
  rounds). With all 1024 buffers in the kernel instead of 16, 16 KiB took 3189: more than `net::recv`.
- `fs::read_at` of 64 bytes of `/dev/zero`: 785 to 794 ns into a `BytesMut` against 775 to 785 into a `Vec`.
- Several reads of a file at once did not help. 512 MiB on an NVMe drive (f2fs), not cached, chunks of 128 KiB: a loop of `fs::read_at` 1.86
  GB/s, `read_file` 1.89, with 4, 8 and 16 at once 1.84, 2.03 and 1.97, where the ranges overlap (medians of seven). Cached, `read_file` is
  as fast as the loop (7.74 against 7.95, ranges overlap). The kernel reads ahead by itself. So `read_file` has one in flight.
- `File`, cached files, one pinned core, 2027-01-02, medians of 15. `File::read_at` of 1 KiB takes what `fs::read_at` does: 1.19 against 1.19 µs (f2fs), 1.21
  against 1.21 (ext4). `read_to_end` against that of the standard library: 1 KiB 2.7 against 2.2 µs, 64 KiB 5.3 against 5.4 (f2fs) and 4.4 against 4.0
  (ext4), 64 MiB 44.9 against 44.0 ms and 38.5 against 37.5. On tmpfs each read takes 6.6 µs or more, `fs::read_at` too, and a `read_to_end` of 1 KiB 13.1 against 1.7.
  Asking for the size before the first read made that 26.5 on tmpfs, and 64 MiB no faster: so it is asked after a first full chunk.
- A future (`Op`, with a waker of its own that is woken) against a callback (`start_entries` with an owner) and the bare `io-uring` crate with
  the same flags, 2026-12-29: a receive of 64 bytes that come after it was started took 1324, 1293 and 1264 ns in groups of 32, and 2004, 1951
  and 1897 one at a time, on Unix sockets without the time of the writes; a NOP 132, 113 and 93, and 423, 400 and 371 (medians of 15
  alternating rounds of 25,000 to 100,000; a second run was within 3 %). The executor is a flag for each task: a real one adds its own cost.
- Sockets (QA.md Q42), 2026-12-29, 32 TCP connections on loopback with 64 bytes on each in a round, without the time of the writes: `net::recv`
  took 4472 to 4803 ns, `TcpStream::read` 4795 to 4884, with a time limit 4887 to 5096, and a blocking `read` of the standard library, whose
  bytes were there, 4055 to 4099 (the medians of four runs of 7,200 rounds, two for the standard library, in every order of the four). One UDP
  message to itself and back 5.4 µs against 4.0; to connect, accept and close 46.3 against 43.1. To keep the timer on the heap made the future
  of a read smaller (224 bytes for 368) and not faster.
- Timers (QA.md Q46), 2026-12-29, against the commit before: a NOP 117.1 ns for 116.8, with a task 119.3 for 119.4, dropped 645 for 647, for an owner
  110.2 for 110.1 (medians of seven alternating runs; the ranges overlap). `UnixStream::read` of a byte that comes after it was started, one at a time,
  with the write: 3045 ns for 3049 without a time limit, and 3142 for 4232 with one (medians of three alternating runs of 280,000). The limit
  costs about 90 ns for 1180: it was a timer of the kernel and its cancel for each read.
- No kernel timer with `TaskRun::Immediate` and `Cooperative` (Q46), 2026-12-29: while a timer waits, a NOP and its `park` take 536 ns against 437, as each
  sleep is told how long it may last. Without a timer, and with `Deferred`, nothing changes (medians of three alternating runs of 9 rounds of 150,000).
- Multishot accept (Q48), 2026-12-29, one pinned core, TCP on loopback, only the time to take connections that were there: 64 at once with `incoming`
  2.45 µs each for 3.44, with `accept`, which asks for the address, 3.09 for 3.58; one at a time 3.87 for 4.14 and 4.18 for 3.96, where the ranges
  overlap (medians of three runs of 7 rounds).
- The same for a `UnixListener`, 2026-12-29, medians of 7 rounds, three runs: 64 at once with `incoming` 2.31 µs each for 3.09, with `accept` 2.66 for 3.09.
  If the server waits before each connection comes, all of its time but the connect: 14.8 for 15.7, and over TCP 12.4 for 16.8. A single one that
  is there before the server asks costs more, 6.3 for 3.3: the kernel tries again after each connection, unless the socket says that none is
  left (`is_empty` in `io_accept`, Linux 7.0). TCP does, a Unix socket does not.
- Messages of UDP (Q49), 2026-12-29, one pinned core, 64 bytes on loopback, without the time of the sends, medians of 7 rounds, three runs: 32 at once with
  `Pool::recv_from` 677 to 707 ns each, with `UdpSocket::recv_from` 1302 to 1394; of 1400 bytes 737 to 1210 for 1346 to 1872. One at a time 1531 to
  1551 for 1447 to 1473. To copy each message out of the pool made no difference that could be seen.
- `udp_recv_from_multishot` (Q50), 2026-12-29, one pinned core, loopback, without the time of the sends, medians of 7 rounds, three runs within 3 %: 64
  bytes, 8 at once 0.89 µs each for 1.41, 32 at once 0.77 for 1.38, 100 at once 0.75 for 1.37; 1400 bytes, 32 at once 0.85 for 1.45. One message for which
  the server waits 1.67 for 2.30, one that is there already 1.61 for 1.51. A socket that is made for one message and dropped 23.0 for 21.4.
- Idle multishot entries that can be stopped (QA.md Q51), old against new, medians of alternating runs of 9 rounds: a NOP 154.2 against 153.6 ns (32 at a
  time) and 458.8 against 455.8 (one at a time), 1000 operations on 64 slots 329 against 333 ns each, a UDP message through a multishot entry with its
  send 4774 against 4809, one of a pool on TCP 9148 against 9226. All within the spread of the runs.
- How late a timer is, in microseconds, median and most, with ticks of 1 ms and the next sleep begun right after the last, 1 ms to 6 s: 996 to 1257 and
  up to 1340 for a `GlobalTimer`, 770 to 999 and up to 1930 for a ring. A tick of that is the rounding.
- What did not help, in the same measurements: handing a waker to the `WorkQueue` in registers instead of as a `Work`. Cloning and
  waking a waker is about 2 % of the time outside the kernel (IBS samples).

## Invariants

- What the kernel may still use is never freed. It lives in the `Op`, then in the slot if the future is dropped, and is
  leaked if the ring closes before the kernel is done.
- A ring that closes with something in flight says so (QA.md Q58): `Slots::close` hands out `Work::Lost` for each task that waits for an operation and
  `Work::Close` for each owner of entries or of an inbox, `Ring::close` gives them to the `WorkQueue` once the ring is closed, and `Farewell` of the
  scheduler does them, each on its own. An owner hears `Completions::closed`; the streams wake their tasks there, which end with `NotConnected`. An
  operation that is polled after that is asked what its future says (`Operation::lost`, Q59): the slot of its token is gone (`Polled::Lost`), or `Aside` heard
  `closed` and keeps it as `State::Lost`. One without a buffer of the caller leaks what the entry points to and ends with `RingError::Closed`; any other is
  leaked whole, and its future stays pending: who polls it asks `Handle::is_closed`.
- The thread sleeps only in the kernel, on the ring, so that a completion always ends the sleep (QA.md Q38). If the kernel refused the
  queued entries while the ring shuts down, `Ring::wait` sleeps without them. If it refuses even that, nothing can come any more: the
  shutdown ends, and what is in flight is leaked.
- `Extension::publish` runs before the scheduler enters the kernel, wherever that is. For the early submit of a full queue `Pending` has
  a `Weak` to the extension: handles that outlive the scheduler keep `Pending`, but not the extension.
- The core decides nothing about time or order (QA.md Q19), and does each step once (Q26).
- No foreign code runs while the state (`Shared::core`) is borrowed: not wakers (clone, wake, drop), owners, operations or
  dropped data. Two exceptions: `Handle::with_submitter`, and `WorkQueue::push` and `cancel_later`, which only keep what they are given. Using the ring
  inside either panics.
- The work of completions is done only by the scheduler, never by a `Handle`, and its order is the kernel's. What the `WorkQueue` has
  is always older than what the ring still has.
- An id is never used twice, so a late cancel, an old `Token` or a late message reaches nothing. The id is the slot and its
  generation, 56 bits together, and travels whole in `user_data`. A slot whose generations are used up is retired and not replaced:
  with 2048 slots that is after 2^45 uses of one.
- Of the table, the slot and the state decide together what is read. Whoever takes a waker, an owner or data out of a slot changes its
  state at once.
- An operation that waited is noted as in flight before any code of the scheduler runs again: that code can panic, and the kernel has
  the buffer.
- The extension is dropped after the ring is closed, so it can own memory registered with the kernel. It is leaked if something is in
  flight then.
- What was to be cancelled is asked for until it ended. Nothing else would end an idle read whose future is gone.
