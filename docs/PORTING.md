# Porting rules

Source: `../monoio-gatotkaca-zc`, read at commit `5d471bf`. What is out of scope: not decided ([TODO.md](TODO.md)).

| Id | Rule | Why | Who |
|---|---|---|---|
| R1 | The new code is a library crate in this repository. | [QA.md](QA.md) Q1 | user |
| R2 | A behaviour gets its row in [PARITY.md](PARITY.md) before it is ported. | A port is done when the table says so. | agent |
| R3 | Copied source code keeps the source's `LICENSE-*` and `NOTICE`. | The source is a fork under MIT OR Apache-2.0. | agent |

## Not settled yet

- Target versions (Rust, minimum kernel, crate versions) and code layout.
- How faithful the first port is, and the bug policy.
- Features to drop.
- What to decouple.
- Conversion rules: names (crate, library, macros), public interface, errors, concurrency model, dependencies.
- How parity is shown, and what "done" means.
- Order of work.
- Performance, security and documentation requirements.
