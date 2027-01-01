set shell := ["bash", "-euo", "pipefail", "-c"]

# cargo is often not on PATH in non-login shells (agents, ssh).
export PATH := env_var("PATH") + ":" + env_var("HOME") + "/.cargo/bin"

export CARGO_TARGET_DIR := env("CARGO_TARGET_DIR", justfile_directory() / "target")

# List the recipes.
default:
    @just --list

# Format everything.
fmt: fmt-shell
    cargo fmt --all

# Format check and lint, of the whole workspace and of the feature sets it hides. Writes nothing.
check: check-shell
    cargo fmt --all -- --check -l
    @[[ "$(cargo tree -q -p gatotkaca-iouring-contracts -e all --prefix none | wc -l)" == 1 ]] || { echo "gatotkaca-iouring-contracts has a dependency (docs/QA.md Q20)"; exit 1; }
    @! cargo tree -q --workspace -e all --target all --prefix none | grep -E '^libc v[^ ]*-' || { echo "libc is not a stable version (docs/QA.md Q57)"; exit 1; }
    scripts/check_unwrap.sh
    scripts/check_option.sh
    scripts/check_tests_gated.sh
    @! grep -rnE '^[^/"]*\b(loop|while)\b' crates/gatotkaca-iouring-core/src --include='*.rs' || { echo "gatotkaca-iouring-core does each step once: trying again is for gatotkaca-iouring-scheduler (docs/QA.md Q26)"; exit 1; }
    @! grep -rnE '^[^/]*(io::Error::(new|other)\(|ErrorKind::[A-Za-z]+\.into\(\)|from_raw_os_error\((libc::|-?[0-9]))' src crates/*/src --include='*.rs' --exclude-dir=errors || { echo "an error we make ourselves is a constant of gatotkaca-iouring-contracts/src/errors.rs (docs/QA.md Q29)"; exit 1; }
    @! grep -rnE '^[^/]*\bpub use (::)?(gatotkaca_iouring_|io_uring|libc)' crates/gatotkaca-iouring-core/src --include='*.rs' || { echo "gatotkaca-iouring-core re-exports nothing of another crate (docs/QA.md Q52)"; exit 1; }
    cargo clippy -q --workspace --all-targets --message-format=short -- -D warnings
    cargo clippy -q --workspace --lib --message-format=short -- -D warnings -D clippy::panic -D clippy::unreachable -D clippy::todo -D clippy::unimplemented -D clippy::disallowed_methods
    cargo clippy -q -p gatotkaca-iouring-core --lib --no-default-features --message-format=short -- -D warnings
    cargo clippy -q -p gatotkaca-iouring-core --lib --no-default-features --features fs --message-format=short -- -D warnings
    cargo clippy -q -p gatotkaca-iouring-core --lib --no-default-features --features net --message-format=short -- -D warnings
    @# Hooks of newer kernels are left out: the rest still builds without them (docs/QA.md Q33). Apart, not to build the usual one again.
    GK_RING_KERNEL=6.13 cargo clippy -q -p gatotkaca-iouring-core --all-targets --target-dir "$CARGO_TARGET_DIR/older" --message-format=short -- -D warnings
    GK_RING_KERNEL=5.0 cargo clippy -q -p gatotkaca-iouring-core --lib --no-default-features --target-dir "$CARGO_TARGET_DIR/older" --message-format=short -- -D warnings
    cargo clippy -q -p gatotkaca-iouring-streams --lib --no-default-features --message-format=short -- -D warnings
    cargo clippy -q -p gatotkaca-iouring-streams --lib --message-format=short -- -D warnings
    cargo clippy -q -p gatotkaca-iouring-scheduler --lib --message-format=short -- -D warnings
    cargo clippy -q -p gatotkaca-iouring-timers --lib --message-format=short -- -D warnings
    @# The one library, with each feature alone and with none: a feature that lacks another it needs shows only so (docs/QA.md Q60).
    @for feature in "" contracts ring fs net scheduler bytes timers streams; do cargo clippy -q -p adaptif-gatotkaca-iouring --all-targets --no-default-features --features "$feature" --message-format=short -- -D warnings || { echo "adaptif-gatotkaca-iouring does not build with only the feature '$feature'"; exit 1; }; done
    @[[ "$(sed -n '/^\[features\]/,/^\[dependencies\]/p' Cargo.toml | grep -cE '^[a-z-]+ = ')" == 9 ]] || { echo "a feature of adaptif-gatotkaca-iouring was added or removed: the list in the line above follows it"; exit 1; }

# The done gate: run before declaring work finished.
verify: check test miri-fast

build:
    cargo build -q --workspace

# Every shell script in the repository, tracked or new: what `just fmt` formats.
shell_files := "git ls-files -z --cached --others --exclude-standard -- '*.sh'"

fmt-shell:
    {{ shell_files }} | xargs -0 -r shfmt -w -i 4 -ci

check-shell:
    {{ shell_files }} | xargs -0 -r shellcheck
    {{ shell_files }} | xargs -0 -r shfmt -d -i 4 -ci

# sccache and mold are used when installed, and only from here: written into a Cargo.toml or .cargo/config.toml they
# would leak into cross builds. mold: unix except Apple.
export RUSTC_WRAPPER := `command -v sccache || true`
export RUSTFLAGS := if os() == "macos" { "" } else if os_family() == "unix" { `command -v mold >/dev/null && echo "-C link-arg=-fuse-ld=mold" || true` } else { "" }

# A recipe that builds for another target starts each command with `env -u RUSTFLAGS`: mold is the host's linker.

# Every test run is watched. A check comes once a minute and prints a NAG line. It kills the run after
# `stall_checks` checks in a row with no new progress, and at a total ceiling however much progress there is.
# Progress is a marker line not seen before (`--OK-- name`, `--KO-- name`, `--PROGRESS-- name counters`) or a test
# libtest reports as done; a line repeated unchanged is not. Passing runs show counts, failing ones everything but
# the passes; the whole output stays in the log under the target directory. A test that declares a longer quiet
# step is run with `just stall_checks=6 test-watch <filter>`.
export nag_seconds := "60"
export stall_checks := "3"

# Miri and loom run in two tiers. The fast tier is every test outside a module named `full`, under a deadline that
# fails the run: run it on every change. The full tier adds the `full` modules and more seeds, and starts only
# after the fast tier passes. An optional filter narrows either to one module. `miri-fast` is part of `verify`;
# `loom-fast` joins it when the repository has such tests (docs/TODO.md).
# They need a nightly toolchain with the miri component, and the loom models behind `cfg(loom)` in tests whose
# path contains `loom`.
# 240 s: the fast tier of miri takes more than two minutes here, and was over 180 once, right after every manifest had changed.
fast_deadline := "240"
# The nightly miri runs on, pinned for the same reason rust-toolchain.toml pins stable: miri's checks and flags change
# from one nightly to the next.
nightly := "nightly-2026-12-14"
full_deadline := "1800"
miri_flags := "-Zmiri-strict-provenance -Zmiri-symbolic-alignment-check"

# watch <name> <ceiling seconds> <must run a test: 0|1> <command...>
watch := '''
count() { { grep -a -o -E -- "$1" "$2" || true; } | wc -l; }
progress() {
    local marks dots
    marks="$({ grep -a -o -E -- '--(OK|KO|PROGRESS)-- .*' "$1" || true; } | sort -u | wc -l)"
    dots="$({ grep -a -o -E '^[.]+' "$1" || true; } | tr -d '\n' | wc -c)"
    echo $((marks + dots))
}
watch() {
    local name="$1" ceiling="$2" need="$3" dir log pid code=0 start=$SECONDS next now
    local seen=0 quiet=0 checks=0 shown=0 lines stalled=0 ok ko passed
    shift 3
    dir="${CARGO_TARGET_DIR:-target}/test-logs"
    mkdir -p "$dir"
    log="$dir/$name.log"
    : >"$log"
    timeout -k 10 "$ceiling" "$@" >"$log" 2>&1 &
    pid=$!
    # However this script ends, the run does not outlive it.
    trap 'kill -TERM "$pid" 2>/dev/null || true' EXIT
    trap 'exit 130' INT TERM HUP
    next=$((SECONDS + $nag_seconds))
    while kill -0 "$pid" 2>/dev/null; do
        sleep 0.2
        ((SECONDS >= next)) || continue
        next=$((SECONDS + $nag_seconds))
        checks=$((checks + 1))
        now="$(progress "$log")"
        if ((now > seen)); then quiet=0; else quiet=$((quiet + 1)); fi
        seen=$now
        lines="$(wc -l <"$log")"
        { head -n "$lines" "$log" | tail -n +$((shown + 1)) | grep -a -o -E -- '--(KO|PROGRESS)-- .*' || true; } | awk '!again[$0]++' | tail -n 20
        shown=$lines
        echo "NAG   $name: check $checks, $((SECONDS - start)) s, progress $now, quiet $quiet of $stall_checks"
        if ((quiet >= $stall_checks)); then
            stalled=1
            kill -TERM "$pid" 2>/dev/null || true
            break
        fi
    done
    wait "$pid" || code=$?
    trap - EXIT INT TERM HUP
    ok="$(count '--OK-- ' "$log")"
    ko="$(count '--KO-- ' "$log")"
    passed="$({ grep -a -o -E '[0-9]+ passed;' "$log" || true; } | awk '{ n += $1 } END { print n + 0 }')"
    if ((stalled || code != 0 || ko > 0)); then
        sed -E -e '/--PROGRESS-- /d' -e '/--OK-- |^[.]+/ { s/--OK-- .*//; s/^[.]+( [0-9]+\/[0-9]+)?//; /^$/d; }' "$log"
        { grep -a -o -E -- '--PROGRESS-- .*' "$log" || true; } | tail -n 5
    fi
    echo "tests $name: $ok --OK--, $ko --KO--; libtest passed $passed. Log: $log"
    if ((stalled)); then
        echo "FAIL  stalled: no new progress in $stall_checks checks. Name the cause before running it again."
        exit 1
    fi
    if ((code == 124 || code == 137)); then
        echo "FAIL  over the $ceiling s ceiling. A hang is a finding; otherwise split the test or model."
        exit 1
    fi
    ((code == 0)) || exit "$code"
    if ((ko > 0)); then
        echo "FAIL  a --KO-- in a run that passed: a test that never called pass()"
        exit 1
    fi
    if ((need && passed == 0)); then
        echo "FAIL  no test ran"
        exit 1
    fi
}
# Loom reads limits from the environment, and a run they cut short passes.
for variable in $(compgen -e LOOM_ || true); do unset "$variable"; done
'''

# Every test, watched. The build is outside the clock.
test:
    #!/usr/bin/env bash
    set -euo pipefail
    {{ watch }}
    cargo test -q --workspace --no-run
    watch test {{ full_deadline }} 0 cargo test -q --workspace

# The tests a filter selects, watched: one big test while it is being written or debugged.
test-watch *filter:
    #!/usr/bin/env bash
    set -euo pipefail
    {{ watch }}
    cargo test -q --workspace --no-run
    watch test-watch {{ full_deadline }} 1 cargo test -q --workspace {{ filter }}

# Small miri tests. The build is outside the deadline.
miri-fast *filter:
    #!/usr/bin/env bash
    set -euo pipefail
    {{ watch }}
    unset RUSTC_WRAPPER # miri ignores a wrapper, with a warning per build
    export MIRIFLAGS="{{ miri_flags }}"
    cargo +{{ nightly }} miri test -q --workspace --tests --no-run
    watch miri-fast {{ fast_deadline }} 1 cargo +{{ nightly }} miri test -q --workspace --tests {{ filter }} -- --skip full::

# Every miri test over sixteen seeds, after the small ones pass.
miri-full *filter: (miri-fast filter)
    #!/usr/bin/env bash
    set -euo pipefail
    {{ watch }}
    unset RUSTC_WRAPPER
    export MIRIFLAGS="{{ miri_flags }} -Zmiri-many-seeds=0..16"
    watch miri-full {{ full_deadline }} 1 cargo +{{ nightly }} miri test -q --workspace --tests {{ filter }}

# Small loom models. Their own target directory: `--cfg loom` would rebuild the normal one.
loom-fast filter="loom":
    #!/usr/bin/env bash
    set -euo pipefail
    {{ watch }}
    export RUSTFLAGS="${RUSTFLAGS:-} --cfg loom"
    unset CARGO_ENCODED_RUSTFLAGS
    cargo test -q --workspace --tests --target-dir "${CARGO_TARGET_DIR:-target}/loom" --no-run
    watch loom-fast {{ fast_deadline }} 1 cargo test -q --workspace --tests --target-dir "${CARGO_TARGET_DIR:-target}/loom" {{ filter }} -- --skip full::

# Every loom model, after the small ones pass.
loom-full filter="loom": (loom-fast filter)
    #!/usr/bin/env bash
    set -euo pipefail
    {{ watch }}
    export RUSTFLAGS="${RUSTFLAGS:-} --cfg loom"
    unset CARGO_ENCODED_RUSTFLAGS
    watch loom-full {{ full_deadline }} 1 cargo test -q --workspace --tests --target-dir "${CARGO_TARGET_DIR:-target}/loom" {{ filter }}

# After a phase is merged, in the main checkout: remove what miri and loom built and the records of worktrees whose
# directory is gone, then show the space left. A removed worktree takes its own target directory with it.
clean-leftovers:
    rm -rf "${CARGO_TARGET_DIR:-target}/miri" "${CARGO_TARGET_DIR:-target}/loom"
    git worktree prune
    df -h . | tail -n 1

# Format one Rust file: `just format-file <file.rs>`.
format-file file:
    scripts/format_hook.sh "{{ file }}"
