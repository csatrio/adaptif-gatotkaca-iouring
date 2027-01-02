# AGENTS.md: `gatotkaca-iouring-streams`

Scope: `crates/gatotkaca-iouring-streams/`. The root `AGENTS.md` applies as well; this file adds what is particular to this crate.
Decisions: `docs/QA.md` Q40 to Q44, Q46, Q48 to Q51, Q54, Q61, Q66, Q67; for `ring_bytes` Q13 and Q57.

## What the crate is
The sockets (`src/net/`) and the file (`src/fs/`) of the standard library on the ring, and files and sockets as streams of chunks in `BytesMut`, on the hooks of `gatotkaca-iouring-core`. `src/file.rs`: `read_file`, for files with an end.
`src/pool.rs`: `Pool` and its `Receiver`, multishot for sockets, pipes and terminals, and `Messages`, the same with the senders. `src/room.rs`: `Room`, memory with room for one chunk. `src/buffers.rs`: the memory of a pool. `src/whole.rs`: the loops of `read_exact` and `write_all`, for files and sockets. `for_each` of
both is the task. There is no executor.

## Dependencies
`gatotkaca-iouring-contracts` and `bytes`, and with the feature `io` (on by default) `gatotkaca-iouring-core` (with `fs` and `net`), `gatotkaca-iouring-scheduler`, `io-uring` and `libc`.
The scheduler is there for its `timers` module. `bytes` has a minimum and no upper limit (Q57): it must be the same crate as that of the callers.

## `ring_bytes`
`src/ring_bytes.rs`: the buffer traits of `gatotkaca-iouring-contracts`, implemented for `Bytes` and `BytesMut`, the one shared adapter. It builds without `io`
and needs no ring: keep it so.
- `ForBytes` is the type every implementation there takes as `By`. Do not add a second one.
- `BytesMut::as_mut_ptr` may not be used past the initialized bytes: `write_ptr` takes the pointer of the spare room (`docs/GOTCHAS.md` G7).
- `set_init` sets the length, also to a smaller one, as for `Vec` (G6).
- `tests/bytes.rs`: rows P57 to P59. All but the last test also run under miri, which checks the pointers: `just miri-fast p58`.

## Invariants
- `buffers.rs` makes no system call, so that miri can run it. The entries of the ring are written through raw pointers: the kernel reads the
  tail, which lies in the first of them, at any time.
- The kernel may write to a buffer from `publish` until `take`. Meanwhile it is in `slots`, where nobody touches it.
- What `take` hands out is given back exactly once, also if its bytes were kept (`Receiver::lent`). An ordinary read is not of the pool.
- The group is freed only after it was unregistered, or when the ring is closed. Each stream in flight keeps it, through the ring.
- A stream never waits for a buffer of the pool: without one it does an ordinary read. So streams that hold chunks block nobody.
- No multishot on a ring with `SqPoll`: the kernel can lose the end of a stream (`docs/GOTCHAS.md`). On any ring it can after 33 receives in a
  row, so an entry is renewed before (`RENEW_AFTER`). Only the shutdown cancels one otherwise, and the
  scheduler one that is idle (`Idle`).
- An operation that goes on while no call waits for it is set aside (`Op::set_aside`): the ordinary receive of a stream whose `next` was given up, and the
  read ahead of `read_file`. Otherwise it keeps a slot that its own task can need.
- A dropped stream cancels with `Handle::cancel_or_later`: nobody else knows of its entry.
- Who keeps wakers for an entry of its own implements `Completions::closed` (Q58): after a shutdown that gave up no completion wakes them. `net::Feed` lets its
  entry count as ended and wakes the first in line, which wakes the next as it leaves; `pool::Feed` wakes its task. Each then finds the ring closed.
  An operation of its own without a buffer (`Room`) has `Operation::lost` (Q59); a read or write of a socket stays pending, by decision.
- Nothing is borrowed while code of the executor runs (cloning, waking and dropping a waker). After a waker was stored, the state is looked
  at again.
- Whoever starts a multishot entry offers its slot when the last task that waited for it leaves (`Feed::offer`, `Waits::drop`), withdraws the offer at the
  last completion, and starts none while operations wait for a slot (`Handle::has_waiting`).
- A chunk of the pool for `Messages` begins with `MESSAGE_HEAD` bytes that are not the message; one of an ordinary receive does not. `Receiver::lent`
  tells them apart, and both have the same room for a message.
- A chunk is never longer than its setting says: a `BytesMut` can have more room than was asked for (`Room`).

### `net`
- `src/net/mod.rs` is the index only: `socket.rs` the shared socket, its modes and methods, `stop.rs` limits of time and waiting for room, `errors.rs` the errors, `message.rs` `MessageSocket` and IP addresses, `macros.rs` the methods every socket has; `feed.rs`, `make.rs`, `accept.rs`, `tcp.rs`, `udp.rs` and `unix.rs` the rest.
- The standard library is the measure: a method has its name, result and error. What differs is in the list at the top of `src/net/mod.rs`.
- What cannot wait is the method of the standard library, not one of our own. The exception is `bind` (`make.rs`, Q54): the same steps as there, with the
  options in between. `made_as` in `tests/as_std.rs` compares what they leave. A socket with options is made with `Socket::made`, which reads its limits of time.
- A connect has the limit of a send, as `connect(2)`: `Socket::connect`.
- A time limit is a `Deadline` from the start of the call, never a time that is left. Its timer is one of the ring's own and takes no slot, so it
  also ends what waits for one.
- A time limit cancels with `Op::cancel` and takes the result; dropping the operation would lose what just came.
- A socket for messages sends only through `send_message`: the kernel empties a message that waits.
- `feed.rs`: a task in line is woken only once per place. So whoever leaves the line, in any way, calls `Feed::pass_on`: otherwise something waits
  while a task sleeps. The multishot entry and ordinary operations never run at the same time, but for a UDP receive in non-blocking mode.
- With `udp_recv_from_multishot` every receive and peek of a `UdpSocket` looks at the feed first: one that asks the kernel passes over what waits.
- The buffers of UDP have room for the longest message, whatever the settings say: only the buffer of the caller may cut one.
- A file that the kernel accepted is an `OwnedFd` from its completion on, so that every way out closes it.
- What the kernel notes for the open socket is in `Modes`, which `try_clone` shares.

### `fs`
- `src/fs/mod.rs` is the index only: `file.rs` `File`, `lock.rs` `FileLock`, `options.rs` `OpenOptions`, `metadata.rs` `Metadata` and `FileType`.
- The standard library is the measure, as for `net`. What differs is in the list at the top of `src/fs/mod.rs`.
- A method that is `async` never blocks the thread. What io_uring has no operation for is not `async`, and the list says so.
- `File::std` is for the one call it is made for: it has the descriptor without owning it.
- The position is that of the kernel. Nothing here keeps one of its own.
- A `FileLock` is never unlocked while an operation or another handle has the file, and whatever changes what the path names while it is held (`remove`) is
  an operation that owns the guard. It is handed out only after a look at the path.

## Tests
A method of `File` gets a step in `tests/as_std_file.rs`, the same random calls on the standard library and on ours: `FILE_SEEDS=6000 cargo test --release -p
gatotkaca-iouring-streams --test as_std_file` (about 20 s). `tests/fs.rs` has the rest: opening with all options, metadata, locks, pipes, a closed ring. `tests/lock.rs`
is about `FileLock`, with threads that compete for one.
A method of `net` gets a step in `tests/as_std/scenarios.rs`, which runs on the standard library and on ours (`SHOW=1` with `--nocapture` prints
what each step saw). `tests/as_std_random.rs` does the same with random calls: `AS_STD_SEEDS=1200 cargo test --release -p gatotkaca-iouring-streams --test
as_std_random` (about 1 min). What only the ring can do wrong is in `tests/net.rs`, and for `accept_multishot` in
`tests/accept.rs`, with a random test. Run it longer in a network of its own: its many TCP connections fill the table in which the kernel tracks them, and
then new ones of the whole machine are dropped. `unshare -rn sh -c 'ip link set lo up; ACCEPT_SEEDS=1500 cargo test --offline --release -p
gatotkaca-iouring-streams --test accept every_connection'` (about 5 s).
`tests/udp.rs` is the same for `udp_recv_from_multishot`: `UDP_SEEDS=9000 cargo test --release -p gatotkaca-iouring-streams --test udp every_message` (about
10 s).
`tests/idle.rs`: more sockets than slots. In a network of its own as well: `unshare -rn sh -c 'ip link set lo up; IDLE_SEEDS=2400 cargo test --offline
--release -p gatotkaca-iouring-streams --test idle whoever'` (about 1 min).
`tests/socket_options.rs` is about `SocketOptions` of `gatotkaca-iouring-contracts`, and `bind` and `connect` with them. `tests/file.rs`, `tests/pool.rs`; the settings are in `gatotkaca-iouring-scheduler/tests/settings.rs`. `tests/storm.rs` is random work on random settings:
run it longer after a change to `pool.rs` or `buffers.rs`: `STREAM_SEEDS=12000 cargo test --release -p gatotkaca-iouring-streams --test storm`
(about 50 s). `tests/net_storm.rs` is the same for `net` and for streams of many full buffers, with tasks that are polled only when they are
woken and a kernel that refuses at times: `NET_SEEDS=5000 cargo test --release -p gatotkaca-iouring-streams --test net_storm` (about 40 s). The unit tests of `src/buffers.rs` run under miri.
`tests/memory.rs`: memory and files over time. Calls that are given up at each moment, and sockets, streams and pools that come and go, many times and then three
times as often: the thread holds no more bytes (`common/held.rs` of the core) and the process no more files. What keeps something between two calls gets a test there.
