# Porting rules

Source: `../monoio-gatotkaca-zc`, read at commit `5d471bf`. The unit is its io_uring driver (`monoio/src/driver`), cut to
a ring core with hooks. Out of scope: every module marked `drop` or `later` in the inventory of [PARITY.md](PARITY.md).

| Id | Rule | Why | Who |
|---|---|---|---|
| R1 | The new code is the library crate `gatotkaca-iouring-core` of this workspace. | [QA.md](QA.md) Q64 | user |
| R2 | The source is a reference. A behaviour taken over is recorded in [PARITY.md](PARITY.md); one that is simpler or faster another way is done that way. | [QA.md](QA.md) Q27 | user |
| R3 | Copied source code keeps the source's `LICENSE-*` and `NOTICE`. | The source is a fork under MIT OR Apache-2.0. | agent |
| R4 | Scope, layout and dependencies: QA Q2 to Q4, Q7, Q8, Q19, Q20 and Q64. | | user |
| R5 | Clear bugs are fixed, quirks are not kept. Behaviour is standard per the io_uring documentation (the man pages), and every deviation from it is asked about first. | "fix clear bugs, do not keep quirks, make sure the behavior is standard per uring documentation, and for any deviation ask me" | user |
| R6 | The port reshapes as it goes instead of copying first. The run beside the source at the end carries the proof. | Q19 and Q9 remove what the source's code hangs on, so there is no faithful intermediate step. | agent |
| R7 | Kept things keep their names where the shape allows (`IoBuf`, `IoBufMut` and their methods, `SharedFd`). | A caller moves with few edits. | agent |
| R8 | A speed-up, of the source or our own, goes in when a measurement here shows the gain, and simpler code wins when it does not. | [QA.md](QA.md) Q27 | user |
| R9 | Single thread per ring: the ring and its operations are not `Send`. | As the source; `DEFER_TASKRUN` requires it. | agent |
| R10 | A row is `verified` when its check also ran against the source, else `ported`. | The academy's porting page. | agent |
| R11 | Order: ring core, advanced hooks, `fs`, `net`, side-by-side run. | The hooks are proven before two modules rest on the core. | agent |
