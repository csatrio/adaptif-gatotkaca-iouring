#!/usr/bin/env bash
# No unwrap in the Rust files of the repository (docs/QA.md Q23, Q24). Called by `just check`; it reads the text, so it also
# sees what clippy does not: examples in doc comments, `unwrap_unchecked`, and the relatives of unwrap that never panic.
#   scripts/check_unwrap.sh [<file.rs>...]    without files: every tracked or new one
# Refused: `unwrap`, `expect`, `unwrap_err`, `expect_err` and `unwrap_unchecked` everywhere, silencing clippy's lints for them,
# and any other `unwrap...` or `try_unwrap` without a comment `// UNWRAP: <why>` on its line or directly above it.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
if (($# > 0)); then files=("$@"); else
    files=()
    while IFS= read -r -d '' file; do
        [[ ! -f "$file" ]] || files+=("$file")
    done < <(git ls-files -z --cached --others --exclude-standard -- '*.rs')
fi
((${#files[@]} > 0)) || {
    echo "check_unwrap: no Rust file found" >&2
    exit 1
}
awk '
    function refuse(why) { printf "%s:%d: %s (docs/QA.md Q23, Q24)\n", FILENAME, FNR, why; bad = 1 }
    FNR == 1 { reason = 0 }
    /(\.|::)(unwrap|expect)(_err|_unchecked)?[ \t]*\(/ || /::(unwrap|expect)(_err|_unchecked)?[^A-Za-z0-9_]/ {
        refuse("unwrap and expect are not used, documented or not: match, if let, let-else or `?`"); reason = 0; next
    }
    /clippy::(unwrap|expect)_used/ { refuse("the lint is not silenced"); next }
    # A comment block or an attribute stands between a reason and its line.
    /^[ \t]*\/\// { if ($0 ~ /\/\/ UNWRAP: [^ \t]/) reason = 1; next }
    /^[ \t]*#!?\[/ { next }
    /(\.|::)(try_)?unwrap/ && !reason && !/\/\/ UNWRAP: [^ \t]/ { refuse("say why in a comment `// UNWRAP: <why>` above it") }
    { reason = 0 }
    END { exit bad }
' "${files[@]}"
