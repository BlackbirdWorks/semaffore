#!/usr/bin/env bash
# Prints the ids of the package versions that hold only the cosign / referrer tags of one image digest: reads the JSON
# array of `gh api /orgs/<org>/packages/container/<name>/versions` on stdin; the argument is the digest (sha256:<hex>).
# The tags derived from the digest are sha256-<hex>, sha256-<hex>.sig, .att and .sbom. A version is selected only when
# it has at least one tag and EVERY tag is one of those four: a version with any other tag is never selected.
set -euo pipefail
digest="${1:?usage: signature-versions.sh <sha256:hex>}"
[[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "::error::not a sha256 digest: $digest" >&2; exit 1; }
hex="${digest#sha256:}"
jq -r --arg h "sha256-$hex" '.[] | (.metadata.container.tags // []) as $t
  | select(($t | length) > 0 and all($t[]; . == $h or . == ($h + ".sig") or . == ($h + ".att") or . == ($h + ".sbom"))) | .id' 
