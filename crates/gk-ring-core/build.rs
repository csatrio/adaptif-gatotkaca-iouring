//! Says which hooks of `src/advanced/` exist: `#[cfg(kernel = "6.17")]` stands before what needs Linux 6.17 or newer.
//!
//! The kernel is the one that runs here, or the one that the environment variable `GK_RING_KERNEL` names, such as `6.13`: for a
//! program that will run on another machine.

use std::{env, fs, num::ParseIntError};

/// The versions that brought a feature there is a hook for.
const VERSIONS: [&str; 18] = [
    "5.1", "5.3", "5.5", "5.13", "5.15", "5.17", "5.18", "5.19", "6.0", "6.1", "6.2", "6.4", "6.7", "6.10", "6.12", "6.13", "6.15", "6.17",
];

/// Major and minor of a version or a release, such as `6.17.0-12-generic`.
fn parse(release: &str) -> Result<[u32; 2], String> {
    let numbers: Result<Vec<u32>, ParseIntError> = release.split(|c: char| !c.is_ascii_digit()).take(2).map(str::parse).collect();
    match numbers.as_deref() {
        Ok(&[major, minor]) => Ok([major, minor]),
        _ => Err(format!("{release:?} is no version of a kernel: set GK_RING_KERNEL, such as 6.13")),
    }
}

fn main() -> Result<(), String> {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rerun-if-env-changed=GK_RING_KERNEL");
    // Its time is about that of the last start of the machine: a new kernel is noticed, and nothing is built again without need.
    println!("cargo::rerun-if-changed=/proc/version");
    println!("cargo::rustc-check-cfg=cfg(kernel, values(\"{}\"))", VERSIONS.join("\", \""));

    let release = match env::var("GK_RING_KERNEL") {
        Ok(version) => version,
        Err(_) => fs::read_to_string("/proc/sys/kernel/osrelease")
            .map_err(|error| format!("cannot read the version of the kernel ({error}): set GK_RING_KERNEL, such as 6.13"))?,
    };
    let kernel = parse(&release)?;
    for since in VERSIONS {
        if parse(since)? <= kernel {
            println!("cargo::rustc-cfg=kernel=\"{since}\"");
        }
    }
    Ok(())
}
