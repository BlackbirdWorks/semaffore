#!/usr/bin/env bash
# Tests in an instrumented build, one lcov file for each CI job, and the merge and floor of those files.
#
#   coverage.sh test|emulator|differential|provider-tests <lcov file to write>
#   coverage.sh merge <lcov file to write> <lcov file>...
#   coverage.sh gate <lcov file>
#
# test: every test of a build without the `emulator` feature (no doc test: `cargo llvm-cov` needs nightly for them).
# differential: the two test files that compare with the Go relay and its SDK. emulator: every other file behind the
# feature. provider-tests: the provider suites against an instrumented relay.
# merge and gate need `lcov` 2; provider-tests needs `jq`.
set -euo pipefail

# the line coverage of crates/ below which `gate` fails, the test helpers not counted
floor=90
differential='^(differential|sdk_data)$'

mode=$1
out=$2

# Several tests end a relay process with a signal that leaves it no time to write its profile. In continuous mode (`%c`,
# which on Linux needs relocatable counters) the counters live in the profile file as the process runs.
export RUSTFLAGS=-Cllvm-args=-runtime-counter-relocation
export LLVM_PROFILE_FILE_NAME=semaffore-%p-%m%c.profraw

report() {
  cargo llvm-cov report --locked --lcov --output-path "$out"
}

# The test files behind the feature (by the line that puts them there) whose name `grep "$@"` takes, run once for each
# crate, so that only the crate under test is built with its `emulator` feature.
# --nocapture: the differential test prints its table of answers.
gated() {
  local file name crate
  local -A targets=()
  while IFS= read -r file; do
    name=$(basename "$file" .rs)
    if grep -qE "$@" <<<"$name"; then
      crate=$(cut -d/ -f2 <<<"$file")
      targets[$crate]+=" --test $name"
    fi
  done < <(grep -lx '#!\[cfg(feature = "emulator")\]' crates/*/tests/*.rs)
  if [ ${#targets[@]} -eq 0 ]; then
    echo "no test file behind the emulator feature matches" >&2
    exit 1
  fi
  cargo llvm-cov clean --workspace
  for crate in "${!targets[@]}"; do
    # shellcheck disable=SC2086 # one word for each option and name
    cargo llvm-cov --no-report --locked -p "$crate" --features emulator ${targets[$crate]} -- --nocapture
  done
  report
}

case $mode in
  test)
    cargo llvm-cov clean --workspace
    cargo llvm-cov --no-report --locked --workspace
    report
    ;;
  emulator) gated -v "$differential" ;;
  differential) gated "$differential" ;;
  provider-tests)
    # the folder `cargo llvm-cov` itself builds in, so that the cache of the job `test` serves this build too
    CARGO_TARGET_DIR=$(cargo metadata --locked --no-deps --format-version 1 | jq -r .target_directory)/llvm-cov-target
    export CARGO_TARGET_DIR
    # the documented way for a program that `cargo llvm-cov` does not start itself
    env_of_build=$(cargo llvm-cov show-env --sh)
    eval "$env_of_build"
    cargo llvm-cov clean --workspace
    provider_tests/run.sh
    report
    ;;
  merge)
    inputs=()
    for file in "${@:3}"; do
      inputs+=(--add-tracefile "$file")
    done
    lcov "${inputs[@]}" --output-file "$out"
    ;;
  gate)
    total=$(mktemp)
    trap 'rm -f "$total"' EXIT
    # the files of the total of coverage-report.py: those under crates/ but the test helpers
    lcov --extract "$out" '*/crates/*' --output-file "$total"
    lcov --remove "$total" '*/crates/semaffore-testhelpers/*' --output-file "$total"
    lcov --summary "$total" --fail-under-lines "$floor"
    ;;
  *)
    echo "unknown mode: $mode" >&2
    exit 2
    ;;
esac
