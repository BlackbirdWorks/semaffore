#!/usr/bin/env bash
# Prints the ids of the package versions that only carry staging tags: reads the JSON array of
# `gh api /orgs/<org>/packages/container/<name>/versions` on stdin. A version with any other tag (vX.Y.Z, latest, ...)
# is a released image and is never selected; an untagged version is not selected either. GHCR deletes whole package
# versions (there is no call that removes one tag), so a staging tag on a released digest stays: it is harmless.
set -euo pipefail
jq -r '.[] | (.metadata.container.tags // []) as $t
  | select(($t | length) > 0 and all($t[]; startswith("staging-"))) | .id'
