//! The READMEs of the crates, compiled as doctests of this library.

/// The examples of the README, which use this crate with all its features.
#[cfg(all(doctest, feature = "streams", feature = "scheduler"))]
#[doc = include_str!("../README.md")]
struct Readme;

/// The examples of the contracts crate's README, which use this crate with all its features.
#[cfg(all(doctest, feature = "contracts"))]
#[doc = include_str!("../crates/gatotkaca-iouring-contracts/README.md")]
struct ContractsReadme;

/// The examples of the core crate's README, which use this crate with all its features.
#[cfg(all(doctest, feature = "ring", feature = "fs"))]
#[doc = include_str!("../crates/gatotkaca-iouring-core/README.md")]
struct CoreReadme;

/// The examples of the scheduler crate's README, which use this crate with all its features.
#[cfg(all(doctest, feature = "scheduler", feature = "fs"))]
#[doc = include_str!("../crates/gatotkaca-iouring-scheduler/README.md")]
struct SchedulerReadme;

/// The examples of the streams crate's README, which use this crate with all its features.
#[cfg(all(doctest, feature = "streams"))]
#[doc = include_str!("../crates/gatotkaca-iouring-streams/README.md")]
struct StreamsReadme;
