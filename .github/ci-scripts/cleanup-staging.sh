#!/usr/bin/env bash
# Removes the staging image of a failed release run from ghcr.io. Inputs from the environment:
#   OWNER    the organisation that owns the package
#   PACKAGE  the container package name
#   STAGING  the staging tag of this run (staging-<version>-<run id>)
# Succeeds when there is nothing to remove (no package, no version tagged STAGING) or the version was deleted. Fails on
# any other API error: a cleanup that could not run must not end green. GHCR refuses to delete the last tagged version
# of a package; that happens when the staging image is the only image the package ever had (a first release). Then the
# package is deleted, but only when no version carries a tag other than STAGING (untagged versions are the manifests
# the staging image points at); when another tag exists the script fails and leaves everything in place.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
: "${OWNER:?}" "${PACKAGE:?}" "${STAGING:?}"
base="/orgs/$OWNER/packages/container/$PACKAGE"
err=$(mktemp)
trap 'rm -f "$err"' EXIT

out=""
rc=0
call() { # gh api arguments; sets out and rc, never exits
  rc=0
  out=$(gh api "$@" < /dev/null 2> "$err") || rc=$?
}
missing() { grep -qiE 'HTTP 404|not found' "$err"; }
die() { echo "::error::$1: $(tr '\n' ' ' < "$err")"; exit 1; }

call --paginate "$base/versions"
if [[ "$rc" != 0 ]]; then
  if missing; then echo "package $PACKAGE does not exist; nothing to remove"; exit 0; fi
  die "cannot list the versions of package $PACKAGE"
fi
versions=$(jq -s '[.[][]]' <<< "$out")
ids=$("$here/staging-versions.sh" "$STAGING" <<< "$versions")
if [[ -z "$ids" ]]; then echo "no package version is tagged $STAGING; nothing to remove"; exit 0; fi

while IFS= read -r id; do
  [[ "$id" =~ ^[0-9]+$ ]] || { echo "::error::unexpected version id"; exit 1; }
  echo "deleting package version $id ($STAGING)"
  call -X DELETE "$base/versions/$id"
  if [[ "$rc" == 0 ]]; then echo "deleted package version $id"; continue; fi
  if missing; then echo "package version $id is already gone"; continue; fi
  grep -qi 'last tagged version' "$err" || die "cannot delete package version $id"
  foreign=$(jq -r --arg s "$STAGING" '[.[] | (.metadata.container.tags // [])[] | select(. != $s)] | length' <<< "$versions")
  if [[ "$foreign" != 0 ]]; then
    echo "::error::the staging image is the last tagged version but the package carries $foreign other tag(s): nothing deleted; remove $STAGING by hand"
    exit 1
  fi
  echo "the package holds nothing but the staging image of this run: deleting the package"
  call -X DELETE "$base"
  if [[ "$rc" == 0 ]]; then echo "deleted package $PACKAGE"; exit 0; fi
  if missing; then echo "package $PACKAGE is already gone"; exit 0; fi
  die "cannot delete package $PACKAGE"
done <<< "$ids"
