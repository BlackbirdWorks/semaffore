#!/usr/bin/env bash
# Fails when an SPDX JSON document does not list the crates of the relay: a binary built without `cargo auditable` gives
# an SBOM with the file alone, which a scanner reports as clean whatever is in it.
set -euo pipefail

# crates the relay cannot be built without
crates=(axum serde tokio)

(($# > 0)) || { echo "usage: check-sbom.sh <spdx.json>..." >&2; exit 2; }
failed=0
for sbom in "$@"; do
  if ! names=$(jq -r '.packages[].name' "$sbom"); then
    echo "::error::$sbom is not a readable SPDX document"
    failed=1
    continue
  fi
  missing=()
  for crate in "${crates[@]}"; do
    grep -qx -- "$crate" <<< "$names" || missing+=("$crate")
  done
  if ((${#missing[@]})); then
    echo "::error::$sbom does not list the crates of the binary (missing: ${missing[*]})"
    failed=1
  else
    echo "$sbom: $(wc -l <<< "$names") packages, with ${crates[*]}"
  fi
done
exit "$failed"
