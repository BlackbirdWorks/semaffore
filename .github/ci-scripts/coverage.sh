#!/usr/bin/env bash
# Line coverage with and without the emulator tests, each test run once: coverage.sh <lcov file without them>
#
# First every test of a build without the `emulator` feature, and its report. Then the test files that need the feature,
# added to the same profiles: lcov.info is the report of both. CARGO_LLVM_COV is the program when cargo does not have it.
set -euo pipefail

plain=$1
cov=("${CARGO_LLVM_COV:-cargo}" llvm-cov)

# the test files behind the feature, by the line that puts them there
files=$(grep -lx '#!\[cfg(feature = "emulator")\]' crates/*/tests/*.rs)
crates=$(cut -d/ -f2 <<<"$files" | sort -u)

"${cov[@]}" clean --workspace
"${cov[@]}" --no-report --locked --workspace
"${cov[@]}" report --locked --lcov --output-path "$plain"
# One run for each crate, so that only the crate under test is built with its `emulator` feature.
# --nocapture: the differential test prints its table of answers.
for crate in $crates; do
  gated=()
  for file in $files; do
    if [[ $file == "crates/$crate/"* ]]; then
      gated+=(--test "$(basename "$file" .rs)")
    fi
  done
  "${cov[@]}" --no-report --locked -p "$crate" --features emulator "${gated[@]}" -- --nocapture
done
"${cov[@]}" report --locked --lcov --output-path lcov.info
