#!/usr/bin/env bash
# Creates the ANNOTATED tag TAG on COMMIT through the REST API (git/tags, then git/refs) with the job token, then reads
# it back. Inputs from the environment: TAG, COMMIT (the planned commit), REPO (owner/name), GH_TOKEN. Never overwrites:
# creating a ref that exists is a 422. A `git push` of the tag with the job token is refused by GitHub ("refusing to allow
# a GitHub App to create or update workflow ... without workflows permission") whenever the tagged tree holds a workflow
# file; the API is not known to apply that check, and when it does the script fails with the manual fallback.
set -euo pipefail

: "${TAG:?}" "${COMMIT:?}" "${REPO:?}"
sha_re='^[0-9a-f]{40}([0-9a-f]{24})?$' # SHA-1 or SHA-256 object names
[[ "$COMMIT" =~ $sha_re ]] || { echo "::error::the planned commit is not an object name"; exit 1; }
err=$(mktemp)
trap 'rm -f "$err"' EXIT

refuse() {
  echo "::error::$1 ($(tr '\n' ' ' < "$err")). Fallback for the operator: push the signed tag by hand on the planned commit ($COMMIT): git tag -s $TAG $COMMIT && git push origin refs/tags/$TAG. Then start this workflow again on that commit: the plan step reuses the tag and this job is skipped."
  exit 1
}
mismatch() { echo "::error::$1"; exit 1; }

now=$(date -u +%Y-%m-%dT%H:%M:%SZ)
: > "$err"
created=$(gh api -X POST "repos/$REPO/git/tags" -f "tag=$TAG" -f "message=$TAG" -f "object=$COMMIT" -f type=commit \
  -f "tagger[name]=github-actions[bot]" -f "tagger[email]=41898282+github-actions[bot]@users.noreply.github.com" \
  -f "tagger[date]=$now" < /dev/null 2> "$err") || refuse "creating the tag object of $TAG was refused"
tag_sha=$(jq -r '.sha // empty' <<< "$created")
[[ "$tag_sha" =~ $sha_re ]] || mismatch "the API returned no tag object name for $TAG"

: > "$err"
gh api -X POST "repos/$REPO/git/refs" -f "ref=refs/tags/$TAG" -f "sha=$tag_sha" < /dev/null > /dev/null 2> "$err" \
  || { grep -qi 'already exists' "$err" && mismatch "tag $TAG appeared during the run (reference already exists): start the run again, the plan reuses it"; refuse "creating the ref refs/tags/$TAG was refused"; }

# Read back: the ref is the annotated tag object made above, and that tag points at the planned commit.
ref=$(gh api "repos/$REPO/git/ref/tags/$TAG" < /dev/null)
[[ "$(jq -r '.object.type + " " + .object.sha' <<< "$ref")" == "tag $tag_sha" ]] || mismatch "refs/tags/$TAG is not the annotated tag just made"
target=$(gh api "repos/$REPO/git/tags/$tag_sha" < /dev/null | jq -r '.object.sha')
[[ "$target" == "$COMMIT" ]] || mismatch "tag $TAG points at $target, not at the planned commit $COMMIT"
echo "created annotated tag $TAG on $COMMIT"
