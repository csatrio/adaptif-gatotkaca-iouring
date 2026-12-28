# QA: the decision log

Each entry is a decision with its reason, added when it is made. A changed decision gets a new entry; the old one moves to
"Retired decisions" in [CHANGELOG.md](CHANGELOG.md). Ids are never reused.

| Id | Date | Decision | Why | Who |
|---|---|---|---|---|
| Q1 | 2026-12-28 | The crate is a library; a Cargo workspace can come later. | The source is used as a dependency; the setup binary had no purpose. | user |
