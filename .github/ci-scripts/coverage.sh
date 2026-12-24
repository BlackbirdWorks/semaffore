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
gated=()
for file in $files; do
  IFS=/ read -r _ crate _ name <<<"$file"
  gated+=(-p "$crate" --test "${name%.rs}")
done

"${cov[@]}" clean --workspace
"${cov[@]}" --no-report --locked --workspace
"${cov[@]}" report --locked --lcov --output-path "$plain"
"${cov[@]}" --no-report --locked --all-features "${gated[@]}"
"${cov[@]}" report --locked --lcov --output-path lcov.info
