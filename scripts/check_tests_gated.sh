#!/usr/bin/env bash
# No test is compiled into a library (the user's rule): one who depends on these crates builds only what runs. Called by `just check`.
#   scripts/check_tests_gated.sh [<file.rs>...]    without files: the `src/` of every crate
# Refused in `src/`: a module `tests` or `test` without `#[cfg(test)]` or `#[cfg(all(test, ...))]` directly above it, and a `#[test]`
# or a `#[cfg(test)]` outside such a module. So a helper of the tests lives in the module too, and nothing of them is left in an
# ordinary build. `#[cfg(doctest)]` is free: only `cargo test --doc` sets it. A `tests.rs` file beside a `mod.rs` holds that module's
# tests, declared by `#[cfg(test)] mod tests;` in the `mod.rs`.
# Refused as well: a crate in the build of `adaptif-gatotkaca-iouring` that is not one of ours or of `allowed` below, which is what a
# dependency of the tests would be if it moved among the others.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
allowed='adaptif-gatotkaca-timers|bitflags|bytes|cfg-if|io-uring|libc'
if (($# > 0)); then files=("$@"); else
    files=()
    while IFS= read -r -d '' file; do
        [[ ! -f "$file" ]] || files+=("$file")
    done < <(git ls-files -z --cached --others --exclude-standard -- 'src/*.rs' 'crates/*/src/*.rs')
fi
((${#files[@]} > 0)) || {
    echo "check_tests_gated: no Rust file found" >&2
    exit 1
}
awk '
    FNR == 1 { gate = 0; inside = (FILENAME ~ /(^|\/)tests\.rs$/) }
    inside { next }
    /^#\[cfg\((all\()?test[,)]/ { gate = 1; next }
    /^(pub(\([a-z]+\))? )?mod tests?( \{|;)/ {
        if (gate) { inside = 1; next }
        printf "%s:%d: a module of tests has `#[cfg(test)]` directly above it, or it is compiled into the library\n", FILENAME, FNR
        bad = 1
    }
    /^[ \t]*#\[(tokio::)?test\]/ || /^[ \t]+#\[cfg\((all\()?test[,)]/ || (gate && !/^[ \t]*(#\[|\/\/)/) {
        printf "%s:%d: what is for the tests goes in the module `tests` at the end of the file, behind its one `#[cfg(test)]`\n", FILENAME, FNR
        bad = 1
    }
    !/^[ \t]*(#\[|\/\/)/ { gate = 0 }
    END { exit bad }
' "${files[@]}"
if (($# == 0)); then
    foreign=$(cargo tree -q -p adaptif-gatotkaca-iouring -e normal,build --prefix none | sed 's/ .*//' | sort -u |
        grep -vE "^(adaptif-gatotkaca-iouring|gatotkaca-iouring-.*|$allowed)\$" || true)
    [[ -z "$foreign" ]] || {
        echo "check_tests_gated: built with adaptif-gatotkaca-iouring, and neither ours nor in the list of this script: $foreign" >&2
        exit 1
    }
fi
