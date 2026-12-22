#!/usr/bin/env bash
# List or run the cargo-fuzz targets under fuzz/.
#
# Usage:
#   bash .github/ci-scripts/fuzz.sh --list
#   bash .github/ci-scripts/fuzz.sh --run <target> <seconds>
#   bash .github/ci-scripts/fuzz.sh --smoke [seconds]
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"

max_len=${FUZZ_MAX_LEN:-4096}
item_timeout=${FUZZ_ITEM_TIMEOUT:-10}
cargo_fuzz=${CARGO_FUZZ:-cargo-fuzz}

list_targets() {
    local file
    for file in fuzz/fuzz_targets/*.rs; do
        [[ -e "$file" ]] || continue
        basename "$file" .rs
    done | sort
}

has_target() {
    local want=$1
    list_targets | grep -Fxq "$want"
}

run_target() {
    local name=$1 seconds=$2
    if ! has_target "$name"; then
        echo "unknown fuzz target: $name" >&2
        exit 1
    fi
    if ! [[ "$seconds" =~ ^[1-9][0-9]*$ ]]; then
        echo "seconds must be a positive integer, got: $seconds" >&2
        exit 1
    fi
    if ! command -v "$cargo_fuzz" >/dev/null 2>&1; then
        echo "cargo-fuzz not found: $cargo_fuzz" >&2
        exit 1
    fi
    local target_triple=${FUZZ_TARGET_TRIPLE:-$(RUSTUP_TOOLCHAIN=nightly rustc -vV | awk '/^host:/ { print $2 }')}
    (
        work_corpus=$(mktemp -d)
        trap 'rm -rf "$work_corpus"' EXIT
        corpus_args=("$work_corpus")
        if [[ -d "fuzz/corpus/$name" ]]; then
            corpus_args+=("fuzz/corpus/$name")
        fi
        echo "-> fuzzing $name for ${seconds}s"
        RUSTUP_TOOLCHAIN=nightly "$cargo_fuzz" run \
            --fuzz-dir fuzz \
            --target "$target_triple" \
            "$name" \
            "${corpus_args[@]}" \
            -- \
            "-max_total_time=${seconds}" \
            "-max_len=${max_len}" \
            "-timeout=${item_timeout}"
    )
}

if [[ $# -eq 0 ]]; then
    echo "usage: $0 [--list|--run <target> <seconds>|--smoke [seconds]]" >&2
    exit 1
fi

case "$1" in
--list)
    list_targets
    ;;
--run)
    [[ $# -eq 3 ]] || { echo "usage: $0 --run <target> <seconds>" >&2; exit 1; }
    run_target "$2" "$3"
    ;;
--smoke)
    [[ $# -le 2 ]] || { echo "usage: $0 --smoke [seconds]" >&2; exit 1; }
    seconds=${2:-10}
    targets=$(list_targets)
    if [[ -z "$targets" ]]; then
        echo "no fuzz targets found under fuzz/fuzz_targets" >&2
        exit 1
    fi
    while IFS= read -r target; do
        run_target "$target" "$seconds"
    done <<< "$targets"
    ;;
*)
    echo "usage: $0 [--list|--run <target> <seconds>|--smoke [seconds]]" >&2
    exit 1
    ;;
esac
