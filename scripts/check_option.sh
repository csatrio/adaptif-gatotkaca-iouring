#!/usr/bin/env bash
# No `Option` in the libraries that make up the ring unless it is a must (docs/QA.md Q25). Called by `just check`.
#   scripts/check_option.sh [<file.rs>...]    without files: the `src/` of contracts, core and scheduler
# Refused: a type `Option<...>` (a field, a parameter, a return type) without a comment `// OPTION: <why>` on its line or
# directly above it. What the standard library returns is matched where it arrives and names no type, so it passes. Unit
# tests, from `#[cfg(test)]` to the end of the file, and a `tests.rs` file beside a `mod.rs`, are not looked at.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
if (($# > 0)); then files=("$@"); else
    files=()
    while IFS= read -r -d '' file; do
        [[ ! -f "$file" ]] || files+=("$file")
    done < <(git ls-files -z --cached --others --exclude-standard -- crates/gatotkaca-iouring-{contracts,core,scheduler}/src/'*.rs')
fi
((${#files[@]} > 0)) || {
    echo "check_option: no Rust file found" >&2
    exit 1
}
awk '
    FNR == 1 { reason = 0; tests = (FILENAME ~ /(^|\/)tests\.rs$/) }
    /^#\[cfg\(test\)\]/ { tests = 1 }
    tests { next }
    # A comment block or an attribute stands between a reason and its line.
    /^[ \t]*\/\// { if ($0 ~ /\/\/ OPTION: [^ \t]/) reason = 1; next }
    /^[ \t]*#!?\[/ { next }
    /(^|[^A-Za-z0-9_])Option([ \t]*<|::<| as )/ && !reason && !/\/\/ OPTION: [^ \t]/ {
        printf "%s:%d: a concrete value or a state instead of an Option, or say why it is a must in a comment `// OPTION: <why>` above it (docs/QA.md Q25)\n", FILENAME, FNR
        bad = 1
    }
    { reason = 0 }
    END { exit bad }
' "${files[@]}"
