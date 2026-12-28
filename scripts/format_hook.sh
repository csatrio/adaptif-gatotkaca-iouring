#!/usr/bin/env bash
# Format one Rust file with the Rust formatter and the repository's rustfmt configuration. It is called through
# `just format-file <file>` (the Justfile).
# A file that is not a .rs file of this repository is refused.
#   scripts/format_hook.sh <file.rs>
set -euo pipefail
# macOS guard: begin (light)
# Gated by OS. Before macOS 13 there is no realpath: stand in for it. Nothing happens elsewhere.
if [[ "${GUARD_OS:-$(uname -s)}" == Darwin ]] && ! command -v realpath >/dev/null; then
    realpath() { (cd "$(dirname "$1")" && printf '%s/%s\n' "$(pwd -P)" "$(basename "$1")"); }
fi
# macOS guard: end
[[ $# -eq 1 ]] || {
    echo "usage: $0 <file.rs>" >&2
    exit 2
}
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
f="$(realpath "$1")"
case "$f" in
    "$root"/*.rs) ;;
    *)
        echo "not a .rs file of this repository: $1" >&2
        exit 1
        ;;
esac
rustfmt --edition 2024 --config-path "$root/rustfmt.toml" "$f"
