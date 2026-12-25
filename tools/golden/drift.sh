#!/usr/bin/env bash
# Records the golden rows again at another semaphore version and compares them with the rows in the tree.
#
#   tools/golden/drift.sh [version]     a commit, a tag or a branch of semaphore; main when left out
#
# Every tool with a go.mod of its own that needs neither a relay nor a server takes part. The tools are built in a copy,
# so the pins in the tree do not move. The line that names the semaphore version is not compared. A difference is
# printed and the exit status is 1.
set -euo pipefail

version="${1:-main}"
module=github.com/blackbirdworks/semaphore
root="$(cd "$(dirname "$0")/../.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
export GOWORK=off

resolved="$(cd "$root/tools/golden/segment_ids" && go list -m -f '{{.Version}}' "$module@$version")"
echo "semaphore $version is $resolved"

# prepare <tool>: a copy of the tool at the other version, and the current directory in it
prepare() {
  cp -r "$root/tools/golden/$1" "$work/$1"
  cd "$work/$1"
  go get "$module@$resolved"
  go mod tidy
}

failed=0

# compare <recorded file> <new file>
compare() {
  if diff -u --label "recorded ${1#"$root"/}" --label "semaphore $resolved" \
    <(grep -v '^{"semaphore":' "$1") <(grep -v '^{"semaphore":' "$2") >"$work/diff"; then
    echo "same: ${1#"$root"/}"
  else
    failed=1
    echo "::error::semaphore $version no longer gives the rows of ${1#"$root"/}"
    head -n 40 "$work/diff" | cut -c 1-400
  fi
}

rules="$root/crates/semaffore-rules/tests"
mkdir "$work/new"

prepare segment_ids
go run . "$work/new"
for file in ids.jsonl code_points.jsonl; do
  compare "$root/crates/semaffore/tests/fixtures/segment_ids/$file" "$work/new/$file"
done

prepare urls
go run . "$work/new"
compare "$root/crates/semaffore-config/tests/golden/urls.jsonl" "$work/new/urls.jsonl"

prepare data_contract
go run . "$work/new"
for file in segments.jsonl metadata.jsonl usage.jsonl; do
  compare "$root/crates/semaffore-valkey/tests/golden/data_contract/$file" "$work/new/$file"
done

# semaphore's own contract vectors, copied beside the rows (still in the data_contract copy, which has the version)
vectors="$(go list -m -f '{{.Dir}}' "$module")/sdk/v1/segments/testdata/contract/v1"
for file in ids.jsonl keys.jsonl meta.jsonl usage.jsonl; do
  compare "$root/crates/semaffore-valkey/tests/golden/contract/v1/$file" "$vectors/$file"
done

prepare numbers
go run . >"$work/new/numbers"
compare "$rules/go_number_rows.json" "$work/new/numbers"

prepare jsonlogic
for file in jsonlogic_generated_rows.jsonl jsonlogic_corpus.jsonl jsonlogic_fuzz_rows.jsonl jsonlogic_known_rows.jsonl; do
  go run . <"$rules/$file" >"$work/new/$file"
  compare "$rules/$file" "$work/new/$file"
done

exit "$failed"
