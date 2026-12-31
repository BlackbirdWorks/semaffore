#!/usr/bin/env bash
# Compares the engine with the library semaphore uses on the inputs of the fuzz target jsonlogic_differential.
#
#   tools/golden/differential.sh                 compare the checked-in corpus and fuzz/kept/jsonlogic_differential
#   tools/golden/differential.sh --record        record the checked-in corpus again (after it changed)
#
# Needs cargo and Go. The answers come from tools/golden/jsonlogic, at the semaphore version that module pins.
set -euo pipefail

root="$(cd "$(dirname "$0")/../.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
export GOWORK=off

recorded="$root/crates/semaffore-rules/tests/fixtures/jsonlogic_fuzz_rows.jsonl"
corpus="$root/fuzz/corpus/jsonlogic_differential"
kept="$root/fuzz/kept/jsonlogic_differential"
record=0
case "${1:-}" in
  --record) record=1 ;;
  "") if [[ -d $kept ]]; then corpus="$corpus:$kept"; fi ;;
  *) echo "usage: tools/golden/differential.sh [--record]" >&2; exit 2 ;;
esac

replay() {
  (cd "$root" && SEMAFFORE_FUZZ_CORPUS="$corpus" cargo test --locked -p semaffore-rules --test jsonlogic \
    differential::fuzz_inputs_answer_as_the_library)
}

SEMAFFORE_FUZZ_INPUTS="$work/inputs.jsonl" replay
(cd "$root/tools/golden/jsonlogic" && go run . <"$work/inputs.jsonl" >"$work/rows.jsonl")
if ((record)); then
  cp "$work/rows.jsonl" "$recorded"
fi
SEMAFFORE_FUZZ_ROWS="$work/rows.jsonl" replay
