#!/usr/bin/env bash
# Run cargo-fuzz targets with their seeds, dictionary, input cap and kept corpus (CI and local runs).
#
#   fuzz/run.sh <target|all> [seconds]
#
# Without seconds each target gets its own weekly time. New inputs go to fuzz/kept/<target>, crashing inputs to
# fuzz/artifacts/<target>. MINIMISE=1 then merges the kept corpus and bounds its size (the weekly run).
# Needs a nightly toolchain (RUSTUP_TOOLCHAIN) and cargo-fuzz (CARGO_FUZZ: path to the binary).
set -euo pipefail

cd "$(dirname "$0")/.."
cargo_fuzz=${CARGO_FUZZ:-cargo-fuzz}
export RUSTUP_TOOLCHAIN=${RUSTUP_TOOLCHAIN:-nightly}
# the most one target keeps between runs
max_kept_bytes=$((8 * 1024 * 1024))
# the released cargo-fuzz is a musl binary and would build for musl by default
triple=$(rustc -vV | sed -n 's/^host: //p')

[[ $# -ge 1 && $# -le 2 ]] || { echo "usage: fuzz/run.sh <target|all> [seconds]" >&2; exit 2; }

run_target() {
  local target=$1 seconds=$2 max_len default_seconds status=0
  # max_len: 64 KiB for documents and bodies (the default request body limit), 4 KiB for values the size of a
  # query, a header or a variable. default_seconds: the weekly time, short where longer runs found nothing new.
  case $target in
    bootstrap_yaml | flag_file | set_file | segments_document | yaml_events) max_len=65536 default_seconds=600 ;;
    rule_expression) max_len=65536 default_seconds=600 ;;
    eval_context_json | evaluation_request) max_len=65536 default_seconds=300 ;;
    # the grammars of the rules engine: a case needs few bytes, more only slow each run down
    jsonlogic_structured | query_structured) max_len=4096 default_seconds=600 ;;
    # above the 1 MiB limit of a JSON Logic rule, so that the limit is met
    rule_compile) max_len=1100000 default_seconds=600 ;;
    jsonlogic_recorded) max_len=16 default_seconds=300 ;;
    # one byte is one choice of the grammar
    jsonlogic_differential) max_len=512 default_seconds=600 ;;
    eval_context_json) max_len=65536 default_seconds=300 ;;
    if_none_match | otel_parsers | stream_key_query) max_len=4096 default_seconds=300 ;;
    config_sync_query | dates_durations) max_len=4096 default_seconds=60 ;;
    percentage_rollout | progressive_rollout) max_len=4096 default_seconds=30 ;;
    *) max_len=65536 default_seconds=300 ;;
  esac
  seconds=${seconds:-$default_seconds}

  local kept=fuzz/kept/$target seeds=fuzz/corpus/$target dict=fuzz/dict/$target.dict
  local -a dirs=("$kept") options=("-max_len=$max_len" -timeout=10)
  mkdir -p "$kept"
  [[ -d $seeds ]] && dirs+=("$seeds")
  [[ -f $dict ]] && options+=("-dict=$PWD/$dict")

  echo "-> fuzzing $target for ${seconds}s (max_len $max_len)"
  "$cargo_fuzz" run --target "$triple" "$target" "${dirs[@]}" -- "-max_total_time=$seconds" "${options[@]}" || status=$?

  if [[ ${MINIMISE:-} == 1 ]]; then
    local merged
    merged=$(mktemp -d)
    # the first directory receives the smallest set of the others that reaches the same coverage
    "$cargo_fuzz" run --target "$triple" "$target" "$merged" "$kept" -- -merge=1 "-max_len=$max_len" -timeout=10
    rm -rf "$kept"
    mv "$merged" "$kept"
    # over the bound, the largest inputs go first
    local total size file
    total=$(find "$kept" -type f -printf '%s\n' | awk '{ sum += $1 } END { print sum + 0 }')
    while read -r size file; do
      ((total > max_kept_bytes)) || break
      rm -- "$file"
      total=$((total - size))
    done < <(find "$kept" -type f -printf '%s %p\n' | sort -rn)
    echo "-> kept $(find "$kept" -type f | wc -l) inputs of $target, $total bytes"
  fi
  return "$status"
}

if [[ $1 == all ]]; then
  for source in fuzz/fuzz_targets/*.rs; do
    name=${source##*/}
    run_target "${name%.rs}" "${2:-}"
  done
else
  run_target "$1" "${2:-}"
fi
