# Kernel bug: io_uring sends an empty message to a full Unix datagram socket

Status: found on 2026-12-29, **not reported yet**. The text is written so that it can be sent as it is; see [Sending it](#sending-it).

| | |
|---|---|
| Component | io_uring, `io_uring/net.c`: `io_sendmsg()` and `io_send()` |
| Effect | Data is lost without an error. The receiver gets an empty message in place of the one that was sent. |
| Condition | `IORING_OP_SEND` or `IORING_OP_SENDMSG` on an `AF_UNIX` `SOCK_DGRAM` socket, while the receive queue of the peer is full |
| Reproduced on | Linux 7.0.0-56-generic (Ubuntu 24.04 HWE), x86_64: in each of 40 runs |
| Affected by reading the source | `SENDMSG`: 6.9 and all newer that were read. `SEND`: since 6.10. Mainline (`a79543c10b20`, 2026-12-24): all but a plain `SEND` |
| Regression | `SEND`: yes, by `50220d6ac8ff` ("io_uring/net: get rid of ->prep_async() for send side"), by reading, not by bisection |

## Summary

If the receive queue of a Unix datagram socket is full, a send has to wait. The first, non-blocking attempt of io_uring copies the message out
of the `iov_iter` of the request, then finds the queue full, frees the copy and returns `-EAGAIN`. io_uring keeps the request and tries again
once there is room, but with the same `iov_iter`, which is now at its end. So the second attempt sends a message of 0 bytes, and succeeds.

- The receiver gets an empty message. On many protocols that means something, such as the end.
- The sender gets the result 0, not an error. A program that only looks for a negative result does not notice.
- With `SENDMSG` and `SCM_RIGHTS` the file descriptor arrives, but the bytes that belong to it do not.

`send(2)`, `sendto(2)` and `sendmsg(2)` wait inside the one call, and so keep the message. io_uring should do the same.

It matters wherever many write to one Unix datagram socket, as to a log daemon: the queue is short (`net.unix.max_dgram_qlen`, 512 here,
10 by the kernel's own default), and it is full just when there is most to tell.

## What happens

`unix_dgram_sendmsg()` in `net/unix/af_unix.c` (line numbers of v7.0; the function is the same in mainline):

1. Line 2127: `sock_alloc_send_pskb()` gets memory. If the send buffer of the *sender* is full, it ends here, and nothing was copied yet.
2. Line 2140: `skb_copy_datagram_from_iter()` copies the message. `msg->msg_iter` moves to its end.
3. Line 2243: the receive queue of the *peer* is looked at. If it is full and `MSG_DONTWAIT` is set, the function frees the copy and returns
   `-EAGAIN`. `msg->msg_iter` stays at its end.

For `sendmsg(2)` that is fine: the call is over, and its `msghdr` with it. But io_uring keeps the `msghdr` in `req->async_data` for the next
attempt. From `io_sendmsg()`, v7.0; `io_send()` does the same:

```c
	ret = __sys_sendmsg_sock(sock, &kmsg->msg, flags);

	if (ret < min_ret) {
		if (ret == -EAGAIN && (issue_flags & IO_URING_F_NONBLOCK))
			return -EAGAIN;		/* kmsg->msg.msg_iter was used up */
```

The next attempt, after a poll or in an io-wq worker, begins with `msg_data_left() == 0`.

The write path knows the problem. `io_write()` in `io_uring/rw.c` puts the iterator back before it returns `-EAGAIN`, which is why
`IORING_OP_WRITE` on the same socket works:

```c
ret_eagain:
		iov_iter_restore(&io->iter, &io->iter_state);
```

`io_uring/net.c` calls neither `iov_iter_restore()` nor `iov_iter_revert()`, in v7.0 and in mainline.

### Since when

By reading `io_uring/net.c` of v6.9, v6.10, v7.0 and mainline. Only 7.0 was run.

- **`SEND`.** v6.9 imported the buffer anew in each attempt (`import_ubuf()` in `io_send()`), and so was right. `50220d6ac8ff`, in v6.10,
  moved the import to the preparation, which runs once.
- **`SENDMSG`.** v6.9 already kept the `msghdr` for the next attempt after the first had used it (`io_setup_async_msg()` copies it). Older
  versions were not read.
- **Mainline.** `f0fcba703678` ("io_uring/net: skip the async msghdr for a plain send") sets up a new `msghdr` in each attempt of a plain
  `SEND`, to save time. That should end the bug for this case, although the commit does not mention it. `SENDMSG` still goes the old way, and
  so does a `SEND` with an address, with `MSG_WAITALL`, `IORING_SEND_VECTORIZED`, a registered or a provided buffer, or as a bundle.

## What is affected

Measured with the program below on 7.0.0-56-generic. "Queued" is how many messages filled the queue. The message has 11 bytes.

| How it is sent | Queued | Result | What came | |
|---|---|---|---|---|
| `SEND`, connected | 513 | 0 | 0 bytes | **lost** |
| `SENDMSG`, connected | 513 | 0 | 0 bytes | **lost** |
| `SENDMSG` with `SCM_RIGHTS` | 513 | 0 | 0 bytes and the descriptor | **lost** |
| `SEND` to an address, not connected | 513 | 0 | 0 bytes | **lost** |
| `SEND` with `IOSQE_ASYNC` | 513 | 0 | 0 bytes | **lost** |
| `SEND` with `IORING_RECVSEND_POLL_FIRST`, connected | 513 | 11 | 11 bytes | right |
| the same to an address, not connected | 513 | 0 | 0 bytes | **lost** |
| `WRITE`, `WRITEV`, connected | 513 | 11 | 11 bytes | right |
| `SEND`, only the sender's own buffer is full | 342 | 11 | 11 bytes | right |
| `SEND` on a `socketpair()`, `SOCK_DGRAM` or `SOCK_SEQPACKET` | 2731 | 11 | 11 bytes | right |
| for comparison: `sendto(2)`, which blocks | 513 | 11 | 11 bytes | right |

Each line came out the same in 40 runs, ten at a time. The last one was a program of its own, run once.

Why some are right:

- **The sender's own buffer is full.** That is noticed in step 1, before the copy.
- **Socket pairs.** If the peer is connected back to the sender, its queue has no limit (line 2244), and only the sender's buffer counts. That
  is so for every pair, and for `SOCK_SEQPACKET`, whose sockets are always connected both ways. So a test with one socket pair does not show
  the bug.
- **`POLL_FIRST`.** It waits before the first attempt. On a connected socket the poll looks at the queue of the peer. Without a connection it
  cannot: unless the sender's own buffer is more than half full, it says at once that there is room, and the attempt fails as before.

Not tested: UDP and other protocols. By reading, UDP reserves memory before it copies. Any other `sendmsg` that returns `-EAGAIN` after it took
data from the iterator would lose it in the same way.

## Reproducing it

It needs no library and no privileges. If it says `LOST` anywhere, the kernel has the bug, and the exit status is 1.

```sh
gcc -Wall -O2 -o unix-dgram-empty unix-dgram-empty.c && ./unix-dgram-empty
```

One sender with a large send buffer fills the queue of the receiver. Then the message is submitted, and has to wait. Then the receiver takes
messages until the send is done, and the last one is looked at. The sender's buffer has to hold a whole queue. Here `net.core.wmem_max` was raised, so
the program got the 1 MiB it asked for. The 212992 that is usual elsewhere is enough too. A run that asked for only that much differed in two
points: a socket pair took 555 messages, and `POLL_FIRST` without a connection came out right. By reading, that is because the sender's own
buffer was then more than half full with what it had queued, so the poll did wait. A sender that did not fill the queue itself has no such luck.
If `SEND` shows about as many messages as "only the sender's own buffer is full", the limit is too low for this test.

```c
/*
 * io_uring: a send to an AF_UNIX datagram socket whose receive queue is full
 * arrives as an empty message once there is room.
 *
 * gcc -Wall -O2 -o unix-dgram-empty unix-dgram-empty.c && ./unix-dgram-empty
 *
 * No liburing needed. Exit status: 0 all messages arrived whole, 1 one did
 * not, 2 the test could not run.
 */
#define _GNU_SOURCE
#include <errno.h>
#include <linux/io_uring.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <sys/uio.h>
#include <sys/un.h>
#include <unistd.h>

#define check(call) ({ long r_ = (long)(call); \
	if (r_ == -1) { perror(#call); exit(2); } r_; })

static const char text[] = "the message";
#define LEN (sizeof(text) - 1)

struct ring {
	int fd;
	unsigned *sq_tail, *sq_mask, *sq_array, *cq_head, *cq_tail, *cq_mask;
	struct io_uring_sqe *sqes;
	struct io_uring_cqe *cqes;
};

static void ring_init(struct ring *r)
{
	struct io_uring_params p = { 0 };
	size_t size;
	char *m;

	r->fd = check(syscall(__NR_io_uring_setup, 4, &p));
	size = p.cq_off.cqes + p.cq_entries * sizeof(struct io_uring_cqe);
	if (size < p.sq_off.array + p.sq_entries * sizeof(unsigned))
		size = p.sq_off.array + p.sq_entries * sizeof(unsigned);
	/* One mapping for both queues: IORING_FEAT_SINGLE_MMAP, Linux 5.4. */
	m = (char *)check(mmap(NULL, size, PROT_READ | PROT_WRITE,
			MAP_SHARED | MAP_POPULATE, r->fd, IORING_OFF_SQ_RING));
	r->sqes = (void *)check(mmap(NULL, p.sq_entries * sizeof(*r->sqes),
			PROT_READ | PROT_WRITE, MAP_SHARED | MAP_POPULATE,
			r->fd, IORING_OFF_SQES));
	r->sq_tail = (void *)(m + p.sq_off.tail);
	r->sq_mask = (void *)(m + p.sq_off.ring_mask);
	r->sq_array = (void *)(m + p.sq_off.array);
	r->cq_head = (void *)(m + p.cq_off.head);
	r->cq_tail = (void *)(m + p.cq_off.tail);
	r->cq_mask = (void *)(m + p.cq_off.ring_mask);
	r->cqes = (void *)(m + p.cq_off.cqes);
}

static void submit(struct ring *r, const struct io_uring_sqe *sqe)
{
	unsigned tail = *r->sq_tail, i = tail & *r->sq_mask;

	r->sqes[i] = *sqe;
	r->sq_array[i] = i;
	__atomic_store_n(r->sq_tail, tail + 1, __ATOMIC_RELEASE);
	check(syscall(__NR_io_uring_enter, r->fd, 1, 0, 0, NULL, 0));
}

static int done(struct ring *r)
{
	return __atomic_load_n(r->cq_tail, __ATOMIC_ACQUIRE) != *r->cq_head;
}

static int result(struct ring *r)
{
	int res;

	while (!done(r))
		check(syscall(__NR_io_uring_enter, r->fd, 0, 1,
			      IORING_ENTER_GETEVENTS, NULL, 0));
	res = r->cqes[*r->cq_head & *r->cq_mask].res;
	__atomic_store_n(r->cq_head, *r->cq_head + 1, __ATOMIC_RELEASE);
	return res;
}

enum { CONNECTED = 1, ADDRESS = 2, PAIR = 4, SEQPACKET = 8, OWN_BUFFER = 16,
       WITH_FD = 32 };

static const struct how {
	const char *name;
	int op, what, sqe_flags, ioprio;
} hows[] = {
	{ "SEND", IORING_OP_SEND, CONNECTED },
	{ "SENDMSG", IORING_OP_SENDMSG, CONNECTED },
	{ "SENDMSG with a descriptor (SCM_RIGHTS)", IORING_OP_SENDMSG, CONNECTED | WITH_FD },
	{ "SEND to an address, not connected", IORING_OP_SEND, ADDRESS },
	{ "SEND, IOSQE_ASYNC", IORING_OP_SEND, CONNECTED, IOSQE_ASYNC },
	{ "SEND, IORING_RECVSEND_POLL_FIRST", IORING_OP_SEND, CONNECTED, 0, IORING_RECVSEND_POLL_FIRST },
	{ "SEND to an address, POLL_FIRST", IORING_OP_SEND, ADDRESS, 0, IORING_RECVSEND_POLL_FIRST },
	{ "WRITE", IORING_OP_WRITE, CONNECTED },
	{ "WRITEV", IORING_OP_WRITEV, CONNECTED },
	{ "SEND, only the sender's own buffer is full", IORING_OP_SEND, CONNECTED | OWN_BUFFER },
	{ "SEND, socketpair", IORING_OP_SEND, PAIR },
	{ "SEND, SOCK_SEQPACKET pair", IORING_OP_SEND, PAIR | SEQPACKET },
};

static int test(struct ring *r, const struct how *h)
{
	int type = h->what & SEQPACKET ? SOCK_SEQPACKET : SOCK_DGRAM;
	struct sockaddr_un to = { .sun_family = AF_UNIX };
	socklen_t to_len = sizeof(to);
	struct iovec iov = { (void *)text, LEN };
	union { struct cmsghdr h; char buf[CMSG_SPACE(sizeof(int))]; } c = { 0 };
	struct msghdr msg = { .msg_iov = &iov, .msg_iovlen = 1 };
	struct io_uring_sqe sqe = { 0 };
	int fds[2], big = 1 << 20, sent = 0, came = 0, waited, res, got_fd = 0;
	char buf[64] = "";
	ssize_t n, last = -1;

	if (h->what & PAIR) {
		check(socketpair(AF_UNIX, type, 0, fds));
	} else {
		fds[0] = check(socket(AF_UNIX, type, 0));
		fds[1] = check(socket(AF_UNIX, type, 0));
		/* An abstract name that the kernel picks. */
		check(bind(fds[1], (void *)&to, sizeof(sa_family_t)));
		check(getsockname(fds[1], (void *)&to, &to_len));
		if (h->what & CONNECTED)
			check(connect(fds[0], (void *)&to, to_len));
	}
	/* So that it is the queue of the receiver that is full. */
	if (!(h->what & OWN_BUFFER))
		check(setsockopt(fds[0], SOL_SOCKET, SO_SNDBUF, &big, sizeof(big)));
	if (h->what & ADDRESS)
		while (sendto(fds[0], "old", 3, MSG_DONTWAIT, (void *)&to, to_len) == 3)
			sent++;
	else
		while (send(fds[0], "old", 3, MSG_DONTWAIT) == 3)
			sent++;
	if (errno != EAGAIN) {
		perror("fill");
		exit(2);
	}

	sqe.opcode = h->op;
	sqe.fd = fds[0];
	sqe.flags = h->sqe_flags;
	sqe.ioprio = h->ioprio;
	if (h->op == IORING_OP_SENDMSG) {
		if (h->what & WITH_FD) {
			msg.msg_control = &c;
			msg.msg_controllen = sizeof(c);
			c.h.cmsg_level = SOL_SOCKET;
			c.h.cmsg_type = SCM_RIGHTS;
			c.h.cmsg_len = CMSG_LEN(sizeof(int));
			memcpy(CMSG_DATA(&c.h), &fds[1], sizeof(int));
		}
		sqe.addr = (unsigned long)&msg;
		sqe.len = 1;
	} else if (h->op == IORING_OP_WRITEV) {
		sqe.addr = (unsigned long)&iov;
		sqe.len = 1;
	} else {
		sqe.addr = (unsigned long)text;
		sqe.len = LEN;
	}
	if (h->what & ADDRESS) {
		sqe.addr2 = (unsigned long)&to;
		sqe.addr_len = to_len;
	}
	submit(r, &sqe);
	usleep(20000);
	waited = !done(r);

	/* Make room until the send is done, then look at the last message. */
	while (!done(r)) {
		check(recv(fds[1], buf, sizeof(buf), 0));
		came++;
		check(syscall(__NR_io_uring_enter, r->fd, 0, 0,
			      IORING_ENTER_GETEVENTS, NULL, 0));
		usleep(1000);
	}
	res = result(r);
	while (came < sent + 1) {
		char room[CMSG_SPACE(sizeof(int))];
		struct iovec in = { buf, sizeof(buf) };
		struct msghdr m = { .msg_iov = &in, .msg_iovlen = 1,
				    .msg_control = room, .msg_controllen = sizeof(room) };

		n = recvmsg(fds[1], &m, MSG_DONTWAIT);
		if (n < 0)
			break;
		last = n;
		got_fd = m.msg_controllen > 0;
		came++;
	}
	n = last == LEN && !memcmp(buf, text, LEN) && res == LEN;
	printf("%-44s %3d queued, waited: %-3s  result %2d, came %2zd bytes%s  %s\n",
	       h->name, sent, waited ? "yes" : "no", res, last,
	       got_fd ? " and a descriptor" : "", n ? "ok" : "LOST");
	close(fds[0]);
	close(fds[1]);
	return !n;
}

int main(void)
{
	int bad = 0;

	for (size_t i = 0; i < sizeof(hows) / sizeof(*hows); i++) {
		struct ring r;

		ring_init(&r);
		bad |= test(&r, &hows[i]);
		close(r.fd);
	}
	return bad;
}
```

What it prints here:

```text
SEND                                         513 queued, waited: yes  result  0, came  0 bytes  LOST
SENDMSG                                      513 queued, waited: yes  result  0, came  0 bytes  LOST
SENDMSG with a descriptor (SCM_RIGHTS)       513 queued, waited: yes  result  0, came  0 bytes and a descriptor  LOST
SEND to an address, not connected            513 queued, waited: yes  result  0, came  0 bytes  LOST
SEND, IOSQE_ASYNC                            513 queued, waited: yes  result  0, came  0 bytes  LOST
SEND, IORING_RECVSEND_POLL_FIRST             513 queued, waited: yes  result 11, came 11 bytes  ok
SEND to an address, POLL_FIRST               513 queued, waited: yes  result  0, came  0 bytes  LOST
WRITE                                        513 queued, waited: yes  result 11, came 11 bytes  ok
WRITEV                                       513 queued, waited: yes  result 11, came 11 bytes  ok
SEND, only the sender's own buffer is full   342 queued, waited: yes  result 11, came 11 bytes  ok
SEND, socketpair                             2731 queued, waited: yes  result 11, came 11 bytes  ok
SEND, SOCK_SEQPACKET pair                    2731 queued, waited: yes  result 11, came 11 bytes  ok
```

## A possible fix

Put the iterator back before a retry, as `io_write()` does. Nothing was sent if the protocol returned `-EAGAIN`, so the whole message is due again.

**This patch was not compiled or run.** It is against v7.0 and shows the idea. In mainline the plain `SEND` uses a pointer `msg` in place of
`&kmsg->msg`.

```diff
--- a/io_uring/net.c
+++ b/io_uring/net.c
@@ -546,6 +546,7 @@
 {
 	struct io_sr_msg *sr = io_kiocb_to_cmd(req, struct io_sr_msg);
 	struct io_async_msghdr *kmsg = req->async_data;
+	struct iov_iter_state state;
 	struct socket *sock;
 	unsigned flags;
 	int min_ret = 0;
@@ -567,11 +568,15 @@
 
 	kmsg->msg.msg_control_user = sr->msg_control;
 
+	iov_iter_save_state(&kmsg->msg.msg_iter, &state);
 	ret = __sys_sendmsg_sock(sock, &kmsg->msg, flags);
 
 	if (ret < min_ret) {
-		if (ret == -EAGAIN && (issue_flags & IO_URING_F_NONBLOCK))
+		if (ret == -EAGAIN && (issue_flags & IO_URING_F_NONBLOCK)) {
+			/* the protocol can have consumed data before it failed */
+			iov_iter_restore(&kmsg->msg.msg_iter, &state);
 			return -EAGAIN;
+		}
 		if (ret > 0 && io_net_retry(sock, flags)) {
 			kmsg->msg.msg_controllen = 0;
 			kmsg->msg.msg_control = NULL;
@@ -644,6 +649,7 @@
 	struct io_sr_msg *sr = io_kiocb_to_cmd(req, struct io_sr_msg);
 	struct io_async_msghdr *kmsg = req->async_data;
 	struct io_br_sel sel = { };
+	struct iov_iter_state state;
 	struct socket *sock;
 	unsigned flags;
 	int min_ret = 0;
@@ -679,10 +685,14 @@
 
 	flags &= ~MSG_INTERNAL_SENDMSG_FLAGS;
 	kmsg->msg.msg_flags = flags;
+	iov_iter_save_state(&kmsg->msg.msg_iter, &state);
 	ret = sock_sendmsg(sock, &kmsg->msg);
 	if (ret < min_ret) {
-		if (ret == -EAGAIN && (issue_flags & IO_URING_F_NONBLOCK))
+		if (ret == -EAGAIN && (issue_flags & IO_URING_F_NONBLOCK)) {
+			/* the protocol can have consumed data before it failed */
+			iov_iter_restore(&kmsg->msg.msg_iter, &state);
 			return -EAGAIN;
+		}
 
 		if (ret > 0 && io_net_retry(sock, flags)) {
 			sr->len -= ret;
```

It costs three assignments for each send. The alternative is in `unix_dgram_sendmsg()`: to give the data back to the iterator in its error path, or
to look at the queue before the copy. That would help only this protocol.

The zero-copy sends (`io_send_zc()`, `io_sendmsg_zc()`) return `-EAGAIN` in the same way and should be looked at too. Unix datagram sockets
refuse `SEND_ZC` with `EOPNOTSUPP`, so this bug does not show there.

A test for liburing can be made of the program: the cases `SEND`, `SENDMSG` and `SEND` to an address are enough.

## Until it is fixed

- **Do not let the kernel wait inside the send.** Send with `MSG_DONTWAIT`. The request then ends with `-EAGAIN` and is not tried again, and
  you start a new one with the whole message once there is room.
- **When there is room:** on a connected socket `IORING_OP_POLL_ADD` with `POLLOUT` tells. Without a connection nothing does: try again after a
  pause.
- **`IORING_OP_WRITE`** is right too, on a connected socket.
- **`IORING_RECVSEND_POLL_FIRST` is not enough.** It fails without a connection, and with one another sender can take the room between the poll and
  the send. The second was not tested.
- To notice it: a result of 0 for a message that was not empty.

In this repository `UnixDatagram` and `UdpSocket` of `gatotkaca_iouring_streams::net` do the first (`Socket::send_message`, [QA.md](QA.md) Q43), and
`a_message_that_waits_for_room_is_whole` tests it. `send`, `send_to` and `send_vectored` of `gatotkaca_iouring_core::net` are the plain operations: their
documentation says not to let them wait on such a socket.

## How it was found

`gatotkaca-iouring-streams/tests/as_std.rs` runs the same steps on the sockets of the standard library and on those of the ring. For a send to a full
socket the standard library said 1 and the ring 0. The bare `io-uring` crate did the same, and then a C program without any library.

## Sending it

Nobody was told yet, and no earlier report was found: two web searches, not a search of the mailing list archive itself.

- To `io-uring@vger.kernel.org`, with the maintainers that `scripts/get_maintainer.pl -f io_uring/net.c` names, and `netdev@vger.kernel.org` in copy
  because of `net/unix/`. Plain text, no HTML.
- Subject: `[BUG] io_uring/net: send to a full AF_UNIX datagram socket delivers an empty message`
- The body: "Summary", "What happens", the table of "What is affected", and the program as an attachment.
- They will ask whether it is still there in mainline. By reading it is, for `SENDMSG`. To run the program on a mainline kernel first would settle it.
- With a patch: `Fixes: 50220d6ac8ff ("io_uring/net: get rid of ->prep_async() for send side")` for `SEND`. For `SENDMSG` the first bad commit has still to
  be found. `Cc: stable@vger.kernel.org`.

## Sources

- v7.0: [`io_uring/net.c`](https://github.com/torvalds/linux/blob/v7.0/io_uring/net.c), [`io_uring/rw.c`](https://github.com/torvalds/linux/blob/v7.0/io_uring/rw.c),
  [`net/unix/af_unix.c`](https://github.com/torvalds/linux/blob/v7.0/net/unix/af_unix.c)
- v6.9 and v6.10: [`io_uring/net.c`](https://github.com/torvalds/linux/blob/v6.9/io_uring/net.c), [the same](https://github.com/torvalds/linux/blob/v6.10/io_uring/net.c)
- [`50220d6ac8ff`](https://github.com/torvalds/linux/commit/50220d6ac8ff): the import of the buffer moves to the preparation
- [`f0fcba703678`](https://github.com/torvalds/linux/commit/f0fcba703678): the plain send without the kept `msghdr`
