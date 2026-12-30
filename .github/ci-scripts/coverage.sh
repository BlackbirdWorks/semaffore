#!/usr/bin/env bash
# Tests in an instrumented build, one lcov file for each CI job. `toolkit coverage` merges them and holds the floor.
#
#   coverage.sh test|emulator|differential|provider-tests <lcov file to write>
#
# test: every test of a build without the `emulator` feature (no doc test: `cargo llvm-cov` needs nightly for them).
# differential: the two test files that compare with the Go relay and its SDK. emulator: every other file behind the
# feature. provider-tests: the provider client table (tests/providers.rs) and the web provider sequences, against an
# instrumented relay. provider-tests needs `jq`, Docker, Node.js and npm.
set -euo pipefail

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
# crate, so that only the crate under test is built with its `emulator` feature. `--workspace` and not `-p`: cargo then
# resolves the dependency features as for the job `test`, so its cache serves this build.
# --nocapture: the differential test prints its table of answers.
gated() {
  local file name crate
  local -A targets=()
  # a file that names the feature in any other form would be left out of the coverage without a word
  for file in crates/*/tests/*.rs; do
    if grep -q 'feature = "emulator"' "$file" && ! grep -qx '#!\[cfg(feature = "emulator")\]' "$file"; then
      echo "$file names the emulator feature but is not gated by the line this script selects" >&2
      exit 1
    fi
  done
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
    cargo llvm-cov --no-report --locked --workspace --features "$crate/emulator" ${targets[$crate]} -- --nocapture
  done
  report
}

case $mode in
  test)
    cargo llvm-cov clean --workspace
    cargo llvm-cov --no-report --locked --workspace
    report
    ;;
  # the provider table has its own job
  emulator) gated -v "$differential|^providers\$" ;;
  differential) gated "$differential" ;;
  provider-tests)
    # the folder `cargo llvm-cov` itself builds in, so that the cache of the job `test` serves this build too
    CARGO_TARGET_DIR=$(cargo metadata --locked --no-deps --format-version 1 | jq -r .target_directory)/llvm-cov-target
    export CARGO_TARGET_DIR
    # the documented way for a program that `cargo llvm-cov` does not start itself
    env_of_build=$(cargo llvm-cov show-env --sh)
    eval "$env_of_build"
    cargo llvm-cov clean --workspace
    cargo test --locked --workspace --features semaffore/emulator --test providers
    # the sequences of the web provider, not yet rows of the table: they start and publish to relays of their own
    cargo build --locked -p semaffore --bin semaffore
    (
      cd provider_tests/ofrep-js-web
      npm ci --no-audit --no-fund
      RELAY_BIN=$CARGO_TARGET_DIR/debug/semaffore npm test
    )
    report
    ;;
  *)
    echo "unknown mode: $mode" >&2
    exit 2
    ;;
esac
