#!/usr/bin/env bash
# Removes the staging image of a failed release run from ghcr.io. Inputs from the environment:
#   OWNER    the organisation that owns the package
#   PACKAGE  the container package name
#   STAGING  the staging tag of this run (staging-<version>-<run id>)
# Succeeds when there is nothing to remove (no package, no version tagged STAGING) or the version was deleted. Fails on
# any other API error: a cleanup that could not run must not end green. GHCR refuses to delete the last tagged version
# of a package; that happens when the staging image is the only image the package ever had (a first release). Then the
# package is deleted, but only when no version carries a tag other than STAGING and the cosign tags of its digest
# (untagged versions are the manifests the staging image points at); when another tag exists the script fails and
# leaves everything in place.
# Besides the staging version it deletes the versions whose tags are all derived from the digest of the staging image
# (sha256-<hex>, .sig, .att, .sbom: signature and referrer tags; signature-versions.sh), first. What stays: the untagged
# per-platform manifests of the staging index (GHCR gives no call that lists them without a registry login) and the
# attestations GitHub stores outside the package. Both are unreachable by tag and are removed by the retention of
# untagged versions; an operator may delete them by hand.
# A 404 on the list call is "no package" only when the owner exists (a second read): GitHub answers 404 for a missing
# package, for a wrong owner path and for a token that may not see the package alike.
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
  if missing; then
    # The 404 body is the same for a missing package and a missing owner: confirm the owner before concluding.
    call "/orgs/$OWNER"
    [[ "$rc" == 0 ]] || die "package $PACKAGE answered 404 and the organisation $OWNER cannot be read (wrong owner path or no access)"
    echo "::warning::package $PACKAGE does not exist under $OWNER; nothing to remove"
    exit 0
  fi
  die "cannot list the versions of package $PACKAGE"
fi
versions=$(jq -s '[.[][]]' <<< "$out")
ids=$("$here/staging-versions.sh" "$STAGING" <<< "$versions")
if [[ -z "$ids" ]]; then echo "no package version is tagged $STAGING; nothing to remove"; exit 0; fi

while IFS= read -r id; do
  [[ "$id" =~ ^[0-9]+$ ]] || { echo "::error::unexpected version id"; exit 1; }
  digest=$(jq -r --argjson id "$id" '[.[] | select(.id == $id) | .name][0] // empty' <<< "$versions")
  sigs=$("$here/signature-versions.sh" "$digest" <<< "$versions")
  while IFS= read -r sid; do
    [[ -n "$sid" ]] || continue
    [[ "$sid" =~ ^[0-9]+$ ]] || { echo "::error::unexpected version id"; exit 1; }
    echo "deleting signature/referrer version $sid of $digest"
    call -X DELETE "$base/versions/$sid"
    if [[ "$rc" == 0 ]]; then continue; fi
    if missing; then echo "version $sid is already gone"; continue; fi
    die "cannot delete signature version $sid"
  done <<< "$sigs"
  echo "deleting package version $id ($STAGING)"
  call -X DELETE "$base/versions/$id"
  if [[ "$rc" == 0 ]]; then echo "deleted package version $id"; continue; fi
  if missing; then echo "package version $id is already gone"; continue; fi
  grep -qi 'last tagged version' "$err" || die "cannot delete package version $id"
  hex="${digest#sha256:}"
  foreign=$(jq -r --arg s "$STAGING" --arg h "sha256-$hex" '[.[] | (.metadata.container.tags // [])[]
    | select(. != $s and . != $h and . != ($h + ".sig") and . != ($h + ".att") and . != ($h + ".sbom"))] | length' <<< "$versions")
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
