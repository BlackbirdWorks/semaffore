#!/usr/bin/env bash
# Records every vector that comes from semaphore again, at another version of it, and compares it with the tree.
#
#   tools/golden/drift.sh [version]     a commit, a tag or a branch of semaphore; main when left out
#   tools/golden/drift.sh --record [version]     writes what it recorded into the tree instead of failing
#
# SEMAPHORE_REPO names the repository it is fetched from. The tools run against a copy of that version, so the tree and
# its pins do not move. The line that names the semaphore version is not compared. A difference is printed and the exit
# status is 1; a tool that does not run counts as a difference and the others still run.
set -uo pipefail

record=0
if [[ ${1:-} == --record ]]; then
  record=1
  shift
fi
version="${1:-main}"
repo="${SEMAPHORE_REPO:-https://github.com/blackbirdworks/semaphore}"
module=github.com/blackbirdworks/semaphore
root="$(cd "$(dirname "$0")/../.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
export GOWORK=off
tools="$root/tools/golden"
tree="$work/semaphore"
new="$work/new"
mkdir "$new"

git init -q "$tree" && git -C "$tree" fetch -q --depth 1 "$repo" "$version" && git -C "$tree" checkout -q FETCH_HEAD ||
  { echo "::error::semaphore $version cannot be fetched from $repo"; exit 1; }
resolved="$(git -C "$tree" rev-parse HEAD)"
echo "semaphore $version is $resolved"
local_version="v0.0.0-$(TZ=UTC git -C "$tree" log -1 --date=format-local:%Y%m%d%H%M%S --format=%cd)-${resolved:0:12}"

failed=0
fail() {
  failed=1
  echo "::error::$1" >&2
}

# into <file> <command>: the output of a tool that ran. A tool that failed leaves no file, so that --record cannot
# write empty or partial rows over the recorded ones.
into() {
  local out=$1
  shift
  "$@" >"$out" || { rm -f "$out"; return 1; }
}

# store <new file> <recorded file>
store() {
  if [[ $2 == *.b64 && $1 != *.b64 ]]; then
    base64 -w 76 "$1" >"$2"
  else
    cp "$1" "$2"
  fi
}

# compare <recorded file> <new file>
compare() {
  echo "${1#"$root"/}" >>"$work/compared"
  # a recording stored as base64 is compared as its rows, and written encoded; a tool that writes base64 itself (the
  # cache objects) is compared as it wrote it
  local recorded=$1
  if [[ $1 == *.b64 && $2 != *.b64 ]]; then
    recorded="$work/decoded"
    base64 -d "$1" >"$recorded" || { fail "${1#"$root"/} is not base64"; return; }
  fi
  if [[ ! -f $2 ]]; then
    fail "no rows were recorded for ${1#"$root"/}"
  elif diff -u --label "recorded ${1#"$root"/}" --label "semaphore $resolved" \
    <(grep -v '^{"semaphore":' "$recorded") <(grep -v '^{"semaphore":' "$2") >"$work/diff"; then
    echo "same: ${1#"$root"/}"
  elif ((record)); then
    if store "$2" "$1"; then
      echo "recorded: ${1#"$root"/}"
    else
      fail "${1#"$root"/} could not be written"
    fi
  else
    fail "semaphore $version no longer gives the rows of ${1#"$root"/}"
    head -n 20 "$work/diff" | cut -c 1-300
  fi
}

# module_tool <tool> <args>: a tool with a go.mod of its own, built in a copy that pins the version. A commit that Go
# cannot get from GitHub (SEMAPHORE_REPO) is taken from the fetched tree, under a version that names the commit.
module_tool() {
  local tool=$1
  shift
  cp -r "$tools/$tool" "$work/$tool"
  (cd "$work/$tool" &&
    { go get "$module@$resolved" >/dev/null 2>&1 ||
      go mod edit -require="$module@$local_version" -replace="$module=$tree"; } &&
    go mod tidy >/dev/null 2>&1 && go run . "$@") ||
    { fail "tools/golden/$tool did not run"; return 1; }
}

# files_tool <tool>: a module tool that writes its files itself. They are taken only when it ran, so that a failure half
# way, of the tool or of the copy, leaves none for --record to copy.
files_tool() {
  local out="$work/out-$1" file
  mkdir "$out" && module_tool "$1" "$out" || return 1
  cp "$out"/* "$new"/ && return
  for file in "$out"/*; do
    rm -f "$new/${file##*/}"
  done
  fail "the files of tools/golden/$1 could not be copied"
  return 1
}

# tree_tool <dir> <args>: a tool without a go.mod, run inside the tree
tree_tool() {
  local tool=$1
  shift
  mkdir -p "$tree/zz_golden/$tool"
  cp "$tools/$tool"/*.go "$tree/zz_golden/$tool/"
  (cd "$tree" && go run "./zz_golden/$tool" "$@") || { fail "tools/golden/$tool did not run"; return 1; }
}

config="$root/crates/semaffore-config/tests/golden"
rules="$root/crates/semaffore-rules/tests"
relay="$root/crates/semaffore/tests/fixtures"
http="$root/crates/semaffore-http/tests"
eval_rows="$root/crates/semaffore-eval/tests/golden"
segment_rows="$root/crates/semaffore-core/tests/golden_segments"

files_tool segment_ids
for file in ids.jsonl code_points.jsonl; do
  compare "$relay/segment_ids/$file" "$new/$file"
done
files_tool urls
compare "$config/urls.jsonl" "$new/urls.jsonl"
files_tool data_contract
for file in segments.jsonl metadata.jsonl usage.jsonl; do
  compare "$root/crates/semaffore-valkey/tests/golden/data_contract/$file" "$new/$file"
done

# semaphore's own contract vectors, copied beside the rows
vectors="$tree/sdk/v1/segments/testdata/contract/v1"
for file in ids.jsonl keys.jsonl meta.jsonl usage.jsonl; do
  compare "$root/crates/semaffore-valkey/tests/golden/contract/v1/$file" "$vectors/$file"
done

into "$new/numbers" module_tool numbers
compare "$rules/go_number_rows.json" "$new/numbers"
for file in jsonlogic_generated_rows.jsonl jsonlogic_corpus.jsonl jsonlogic_fuzz_rows.jsonl jsonlogic_known_rows.jsonl; do
  rm -rf "$work/jsonlogic"
  into "$new/$file" module_tool jsonlogic <"$rules/$file"
  compare "$rules/$file" "$new/$file"
done
into "$new/flag_json.jsonl" module_tool flag_json "$config/flag_json.yaml"
compare "$config/flag_json.jsonl" "$new/flag_json.jsonl"

# the flag routes and the in-process segments: tests that use what semaphore does not export
runtime="$tree/internal/relay/flagruntime"
cp "$tools/inprocess_segments/record_test.go" "$runtime/zz_record_test.go"
(cd "$tree" && CASES="$tools/inprocess_segments/cases.jsonl" ROWS="$new/inprocess_segments.jsonl" \
  FLAGS="$http/flag_routes_vectors/flags.yaml" OUT="$new" SOME='{"flags":["bool-flag","nope","obj-flag"]}' \
  go test -count=1 -run 'TestRecordInProcessSegments|TestRecordFlagRoutes' ./internal/relay/flagruntime) ||
  { fail "tools/golden/inprocess_segments did not run"; rm -f "$new"/inprocess_segments.jsonl "$new"/flag_*.json; }
rm "$runtime/zz_record_test.go"
compare "$http/flag_routes_vectors/inprocess_segments.jsonl" "$new/inprocess_segments.jsonl"
for file in flag_change.json flag_configuration_all.json flag_configuration_some.json; do
  compare "$http/flag_routes_vectors/$file" "$new/$file"
done
while read -r tag; do
  grep -qF "$tag" "$http/flag_routes.rs" || fail "the tag $tag of semaphore $version is not in flag_routes.rs"
done <"$new/tags.txt"
cp "$tools/change_feed/record_test.go" "$runtime/zz_record_test.go"
(cd "$tree" && STEPS="$relay/change_feed/steps.json" ROWS="$new/rows.json" \
  go test -count=1 -run TestRecordChangeFeed ./internal/relay/flagruntime) ||
  { fail "tools/golden/change_feed did not run"; rm -f "$new/rows.json"; }
rm "$runtime/zz_record_test.go"
compare "$relay/change_feed/rows.json" "$new/rows.json"

into "$new/request_body_rows.json" tree_tool body
compare "$http/request_body_rows.json" "$new/request_body_rows.json"
into "$new/rule_text_rows.json" tree_tool text
compare "$rules/rule_text_rows.json" "$new/rule_text_rows.json"
into "$new/go_corpus_rows.json" tree_tool rows "$tree/rules"
compare "$rules/go_corpus_rows.json" "$new/go_corpus_rows.json"
into "$new/validation_rows.json" tree_tool validate "$eval_rows/validation_rows.json"
compare "$eval_rows/validation_rows.json" "$new/validation_rows.json"
into "$new/segments_reader.jsonl" tree_tool segments_reader
compare "$config/segments_reader.jsonl" "$new/segments_reader.jsonl"
into "$new/valkey_client.jsonl" tree_tool valkey_client "$resolved"
compare "$config/valkey_client.jsonl" "$new/valkey_client.jsonl"
into "$new/segment_eval.jsonl" tree_tool segments "$segment_rows/flags.yaml" "$segment_rows/members.json" \
  "$new/segment_contexts.jsonl" || rm -f "$new/segment_contexts.jsonl"
compare "$segment_rows/contexts.jsonl" "$new/segment_contexts.jsonl"
compare "$segment_rows/eval.jsonl" "$new/segment_eval.jsonl"
mkdir -p "$tree/zz_golden/eval"
cp "$tools/main.go" "$tree/zz_golden/eval/"
(cd "$tree" && go run ./zz_golden/eval "$eval_rows/flags.yaml" "$new/contexts.jsonl" >"$new/eval.jsonl") ||
  { fail "tools/golden/main.go did not run"; rm -f "$new/eval.jsonl" "$new/contexts.jsonl"; }
compare "$eval_rows/contexts.jsonl" "$new/contexts.jsonl"
compare "$eval_rows/eval.jsonl" "$new/eval.jsonl"
mkdir -p "$tree/internal/relay/bootstrap/zz_golden"
cp "$tools/bootstrap/main.go" "$tree/internal/relay/bootstrap/zz_golden/"
base64 -d "$tools/bootstrap/literals.json.b64" >"$work/literals.json" || fail "literals.json.b64 is not base64"
(cd "$tree" && go run ./internal/relay/bootstrap/zz_golden "$config/bootstrap_base.json" \
  "$work/literals.json" "$tools/bootstrap/extra_rows.json" >"$new/bootstrap_rows.jsonl") ||
  { fail "tools/golden/bootstrap did not run"; rm -f "$new/bootstrap_rows.jsonl"; }
compare "$config/bootstrap_rows.jsonl.b64" "$new/bootstrap_rows.jsonl"

# live_tool <tool> <args>: a recorder of tools/golden/live, which asks the built relay
live_tool() {
  local tool=$1
  shift
  (cd "$tools/live" && go run "./$tool" "$work/relay" "$@") ||
    { fail "tools/golden/live/$tool did not run"; return 1; }
}

# rows that a running relay gives
if (cd "$tree" && go build -o "$work/relay" ./cmd/relayproxy); then
  mkdir "$work/set_file" "$work/flag_matrix" "$work/http" "$new/http"
  live_tool set_file "$work/set_file" "$new/set_file_rows.jsonl" || rm -f "$new/set_file_rows.jsonl"
  compare "$config/set_file_rows.jsonl.b64" "$new/set_file_rows.jsonl"
  python3 -I -B "$tools/flag_matrix/flag_matrix.py" "$work/relay" "$work/flag_matrix" "$new/flag_matrix_rows.jsonl" ||
    { fail "tools/golden/flag_matrix did not run"; rm -f "$new/flag_matrix_rows.jsonl"; }
  compare "$eval_rows/flag_matrix_rows.jsonl" "$new/flag_matrix_rows.jsonl"
  python3 -I -B "$tools/http/http_parity.py" "$work/relay" "$work/http" "$new/http" ||
    { fail "tools/golden/http did not run"; rm -rf "$new/http"; }
  for file in if_none_match.jsonl unauthorized.jsonl auth_states.jsonl; do
    compare "$relay/$file" "$new/http/$file"
  done
else
  fail "the relay of semaphore did not build"
fi

# the rows of the rules tests: the recorded files give the queries and contexts, semaphore the answers
for rows in go_evaluate_rows.json: jsonlogic_rows.json:" "; do
  file="${rows%%:*}"
  rm -rf "$work/jsonlogic"
  into "$new/$file" module_tool jsonlogic "$rules/$file" "${rows#*:}"
  compare "$rules/$file" "$new/$file"
done
into "$new/info_model.json" tree_tool info_model "$tree/internal/relay/api/testdata/fixtures/openapi.json"
compare "$http/golden/info_model.json" "$new/info_model.json"
# the collector rows: a test that uses the test types and the recorded bodies of semaphore
collector="$tree/internal/relay/handler/semaphore"
cp "$tools/collector/record_test.go" "$collector/zz_record_test.go"
(cd "$tree" && ROWS="$new/collector_rows.jsonl" \
  go test -count=1 -run TestRecordCollector ./internal/relay/handler/semaphore) ||
  { fail "tools/golden/collector did not run"; rm -f "$new/collector_rows.jsonl"; }
rm "$collector/zz_record_test.go"
compare "$http/golden/collector_rows.jsonl" "$new/collector_rows.jsonl"

# the answers that semaphore keeps as its own test data, and that are copied here
answers="$tree/internal/relay/corehttp/testdata/fixtures/answers"
same=0
for file in "$relay"/answers/*.txt; do
  if cmp -s "$file" "$answers/$(basename "$file")"; then
    same=$((same + 1))
    echo "${file#"$root"/}" >>"$work/compared"
  else
    compare "$file" "$answers/$(basename "$file")"
  fi
done
echo "same: $same files of crates/semaffore/tests/fixtures/answers"

# compare_tree <recorded dir> <new dir>: every file of either of the two, a README left out
compare_tree() {
  local file
  for file in $( { [[ -d $2 ]] && (cd "$2" && find . -type f); (cd "$1" && find . -type f ! -name README.md); } | sort -u); do
    if [[ -f $1/${file#./} ]]; then
      compare "$1/${file#./}" "$2/${file#./}"
    else
      fail "semaphore $version writes ${1#"$root"/}/${file#./}, which the tree does not hold"
    fi
  done
}

# rows and files that need a running relay, or the readers of semaphore: the recorded files give the cases
if [[ -x $work/relay ]]; then
  fixtures="$root/crates/semaffore-config/tests/fixtures"
  python3 -I -B "$tools/flag_rows/flag_rows.py" "$work/relay" "$work/flag_rows" "$fixtures" "$new/flag_rows" ||
    { fail "tools/golden/flag_rows did not run"; rm -rf "$new/flag_rows"; }
  for file in flag_file_rows.jsonl variation_rows.jsonl flag_file_faults.jsonl; do
    compare "$fixtures/$file" "$new/flag_rows/$file"
  done
  python3 -I -B "$tools/info_config/info_config.py" "$work/relay" "$work/info" "$relay/info_config" "$new/info" ||
    { fail "tools/golden/info_config did not run"; rm -rf "$new/info"; }
  for file in "$relay"/info_config/*.json "$relay"/info_otel_*.json; do
    compare "$file" "$new/info/$(basename "$file")"
  done
  python3 -I -B "$tools/cache/cache.py" "$work/relay" "$work/cache" "$relay" "$new/cache" ||
    { fail "tools/golden/cache did not run"; rm -rf "$new/cache"; }
  compare_tree "$relay/cache-go" "$new/cache/cache-go"
  compare_tree "$relay/cache-go-sets" "$new/cache/cache-go-sets"
fi
into "$new/after_document_rows.jsonl" tree_tool after_document "$config/after_document_rows.jsonl"
compare "$config/after_document_rows.jsonl" "$new/after_document_rows.jsonl"

# every file that the manifest says is recorded was compared above, and nothing else was
python3 -I -B "$tools/manifest.py" --compared "$work/compared" || failed=1

exit "$failed"
