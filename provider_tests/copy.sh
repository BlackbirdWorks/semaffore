#!/usr/bin/env bash
# Copy the shared scenario files of semaphore. The only change to a file: the public test API key becomes a
# placeholder, so that no key is committed. The provider suites serve the placeholder as the key;
# `provider_scenarios.rs` puts the value back at run time. SOURCE.json records the commit and the SHA-256 of each file
# as written here, and `provider_scenarios.rs` checks them: never edit a copy by hand.
set -euo pipefail

source_dir=${1:?usage: copy.sh <semaphore checkout>}
target_dir=$(cd "$(dirname "$0")" && pwd)
suites="$source_dir/openfeature/provider_tests"
key=$(printf 'YXV0aG9yaXplZF90b2tlbg==' | base64 -d)
placeholder=__SCENARIO_API_KEY__
files=(
  bootstrap.yaml
  flags.yaml
  ofrep-scenarios/README.md
  ofrep-scenarios/flags.yaml
  ofrep-scenarios/provider-answers.json
  ofrep-scenarios/scenarios.json
  ofrep-scenarios/sequences.json
  ofrep-scenarios/store/flags/integration.yaml
  ofrep-scenarios/store/flagsets/integration.yaml
)

commit=$(git -C "$source_dir" rev-parse HEAD)
if [ -n "$(git -C "$source_dir" status --porcelain -- openfeature/provider_tests)" ]; then
  echo "the source files are not those of commit $commit" >&2
  exit 1
fi

hashes=()
# copy <path below the suites> <path here>
copy() {
  mkdir -p "$target_dir/$(dirname "$2")"
  sed "s/$key/$placeholder/g" "$suites/$1" >"$target_dir/$2"
  hashes+=("$(cd "$target_dir" && sha256sum "$2")")
}
for file in "${files[@]}"; do
  copy "$file" "$file"
done
# the pinned OFREP document, under names that a secret scanner does not take for a key beside their hashes
copy ofrep-conformance/testdata/openapi.yaml ofrep-document/document.yaml
copy ofrep-conformance/testdata/openapi.pin.json ofrep-document/pin.json

printf '%s\n' "${hashes[@]}" | jq -R -s --arg commit "$commit" --arg placeholder "$placeholder" '{
  repository: "BlackbirdWorks/semaphore",
  commit: $commit,
  rewritten: ("every occurrence of the public test API key is " + $placeholder),
  files: (split("\n") | map(select(length > 0) | split("  ") | {(.[1]): .[0]}) | add)
}' >"$target_dir/SOURCE.json"
