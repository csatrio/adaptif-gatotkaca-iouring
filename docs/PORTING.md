# Porting rules

Source: `../monoio-gatotkaca-zc`, read at commit `5d471bf`. The unit is its io_uring driver (`monoio/src/driver`), cut to
a ring core with hooks. Out of scope: every module marked `drop` or `later` in the inventory of [PARITY.md](PARITY.md).

| Id | Rule | Why | Who |
|---|---|---|---|
| R1 | The new code is the library crate `gk-ring-core` of this workspace. | [QA.md](QA.md) Q15 | user |
| R2 | A behaviour gets its row in [PARITY.md](PARITY.md) before it is ported. | A port is done when the table says so. | agent |
| R3 | Copied source code keeps the source's `LICENSE-*` and `NOTICE`. | The source is a fork under MIT OR Apache-2.0. | agent |
| R4 | Scope, layout and dependencies: QA Q2 to Q4, Q7, Q8, Q15, Q19 and Q20. | | user |
| R5 | Clear bugs are fixed, quirks are not kept. Behaviour is standard per the io_uring documentation (the man pages), and every deviation from it is asked about first. | "fix clear bugs, do not keep quirks, make sure the behavior is standard per uring documentation, and for any deviation ask me" | user |
| R6 | The port reshapes as it goes instead of copying first. The run beside the source at the end carries the proof. | Q19 and Q9 remove what the source's code hangs on, so there is no faithful intermediate step. | agent |
| R7 | Kept things keep their names where the shape allows (`IoBuf`, `IoBufMut` and their methods, `SharedFd`). | A caller moves with few edits. | agent |
| R8 | A speed-up of the source that needs `unsafe` or a second code path is left out until a measurement here asks for it. | The user asked for a much simpler architecture. | agent |
| R9 | Single thread per ring: the ring and its operations are not `Send`. | As the source; `DEFER_TASKRUN` requires it. | agent |
| R10 | A row is `verified` when its check also ran against the source, else `ported`. | The academy's porting page. | agent |
| R11 | Order: ring core, advanced hooks, `fs`, `net`, side-by-side run. | The hooks are proven before two modules rest on the core. | agent |
