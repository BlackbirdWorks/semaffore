#!/usr/bin/env bash
# Prints the ids of the package versions that only carry staging tags: reads the JSON array of
# `gh api /orgs/<org>/packages/container/<name>/versions` on stdin. A version with any other tag (vX.Y.Z, latest, ...)
# is a released image and is never selected; an untagged version is not selected either. GHCR deletes whole package
# versions (there is no call that removes one tag), so a staging tag on a released digest stays: it is harmless.
# With an argument (a staging tag) only the versions whose tags are exactly that one tag are selected: the cleanup of a
# failed run deletes the staging image of that run and nothing else.
set -euo pipefail
only="${1:-}"
jq -r --arg only "$only" '.[] | (.metadata.container.tags // []) as $t
  | select(($t | length) > 0 and all($t[]; startswith("staging-")) and ($only == "" or all($t[]; . == $only))) | .id'
