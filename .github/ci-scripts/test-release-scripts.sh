#!/usr/bin/env bash
# Tests of release-plan.sh and image-tags.sh against scratch data: scratch git repositories and fake lists of existing
# tags. No registry, no network, nothing is published. Run from anywhere: .github/ci-scripts/test-release-scripts.sh
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
pass=0
failed=0

ok() { pass=$((pass + 1)); echo "ok   $1"; }
bad() { failed=$((failed + 1)); echo "FAIL $1"; }

# --- image-tags.sh: the existing tags are a fake list ------------------------------------------------------------
tags_case() { # name, tag, existing (space separated), expected (space separated)
  local got
  got=$(tr ' ' '\n' <<< "$3" | "$here/image-tags.sh" "$2" | tr '\n' ' ' | sed 's/ $//')
  if [[ "$got" == "$4" ]]; then ok "image-tags: $1"; else bad "image-tags: $1 (got '$got', want '$4')"; fi
}
tags_case "first release" v1.0.0 "" "v1.0.0 v1.0 v1 latest"
tags_case "newer minor" v1.1.0 "v1.0.0 v1.0 v1 latest" "v1.1.0 v1.1 v1 latest"
tags_case "newer major" v2.0.0 "v1.1.0 v1.1 v1 latest" "v2.0.0 v2.0 v2 latest"
tags_case "patch of the newest line" v1.1.1 "v1.0.0 v1.1.0" "v1.1.1 v1.1 v1 latest"
tags_case "patch of an older minor never moves v1 or latest" v1.0.1 "v1.0.0 v1.1.0 v1.1 v1 latest" "v1.0.1 v1.0"
tags_case "patch of an older major moves its own v1 but not latest" v1.2.1 "v1.2.0 v2.0.0 latest" "v1.2.1 v1.2 v1"
tags_case "older patch than the highest of its line" v1.0.1 "v1.0.2" "v1.0.1"
tags_case "pre-release moves nothing" v0.2.0-rc.1 "v0.1.0 v0.1 v0 latest" "v0.2.0-rc.1"
tags_case "pre-release of a first release" v1.0.0-rc.1 "" "v1.0.0-rc.1"
tags_case "rerun with the tag already present" v1.0.0 "v1.0.0 v1.0 v1 latest" "v1.0.0 v1.0 v1 latest"
tags_case "staging tags, pre-releases and junk are ignored" v1.0.1 "staging-1.0.0-77 v1.0.0 v9.9.9-rc.1 v1.0.0-rc.1 latest foo" "v1.0.1 v1.0 v1 latest"
tags_case "versions compare as numbers, not text" v1.10.0 "v1.9.0 v1.2.0" "v1.10.0 v1.10 v1 latest"
if "$here/image-tags.sh" v1.0.0-rc.1-x < /dev/null > /dev/null 2>&1; then bad "image-tags: bad suffix accepted"; else ok "image-tags: bad suffix refused"; fi

# The staging tag of the run must be in the listing: an empty or wrong answer fails closed, nothing is printed.
if out=$(printf '' | "$here/image-tags.sh" v1.0.0 staging-1.0.0-5 2>/dev/null); then bad "image-tags: empty listing accepted"; else ok "image-tags: empty listing refused"; fi
[[ -z "$out" ]] && ok "image-tags: empty listing prints nothing" || bad "image-tags: empty listing printed '$out'"
if printf 'v0.9.0\nlatest\n' | "$here/image-tags.sh" v1.0.0 staging-1.0.0-5 > /dev/null 2>&1; then bad "image-tags: listing without staging tag accepted"; else ok "image-tags: listing without staging tag refused"; fi
got=$(printf 'staging-1.0.0-5\n' | "$here/image-tags.sh" v1.0.0 staging-1.0.0-5 | tr '\n' ' ' | sed 's/ $//')
[[ "$got" == "v1.0.0 v1.0 v1 latest" ]] && ok "image-tags: first release with its staging tag listed" || bad "image-tags: first release with staging tag (got '$got')"
if printf 'staging-1.0.0-50\n' | "$here/image-tags.sh" v1.0.0 staging-1.0.0-5 > /dev/null 2>&1; then bad "image-tags: other run's staging tag accepted"; else ok "image-tags: other run's staging tag refused"; fi

# --- import-binary.sh: an artifact download gives 0644, the imported binary must be executable ---------------------
mkdir -p "$work/pre/x86_64-unknown-linux-gnu" "$work/imp"
printf 'bin' > "$work/pre/x86_64-unknown-linux-gnu/semaffore"
chmod 0644 "$work/pre/x86_64-unknown-linux-gnu/semaffore"
if (cd "$work/imp" && SEMAFFORE_PREBUILT="$work/pre" "$here/import-binary.sh" zigbuild --target=x86_64-unknown-linux-gnu.2.36 --release) \
  && [[ -x "$work/imp/target/x86_64-unknown-linux-gnu/release/semaffore" ]]; then
  ok "import-binary: a 0644 input becomes executable"
else
  bad "import-binary: a 0644 input is not executable"
fi

# --- snapshot-image.sh: the amd64 image is picked by its tag, whatever the order of the listing ---------------------
snap_case() { # name, architecture, listing (newline separated), expected output, expected exit status
  local got status=0
  got=$(printf '%s\n' "$3" | "$here/snapshot-image.sh" "$2" 2>/dev/null) || status=$?
  if [[ "$status" == "$5" ]]; then ok "snapshot-image: $1 (status $5)"; else bad "snapshot-image: $1 (status $status, want $5)"; fi
  if [[ "$got" == "$4" ]]; then ok "snapshot-image: $1 (output)"; else bad "snapshot-image: $1 (got '$got', want '$4')"; fi
}
r=ghcr.io/blackbirdworks/semaffore:staging-0.0.1-next-1
snap_case "arm64 listed first" amd64 "$r-arm64"$'\n'"$r-amd64" "$r-amd64" 0
snap_case "amd64 listed first" amd64 "$r-amd64"$'\n'"$r-arm64" "$r-amd64" 0
snap_case "arm64 asked" arm64 "$r-arm64"$'\n'"$r-amd64" "$r-arm64" 0
snap_case "amd64 missing prints nothing" amd64 "$r-arm64"$'\nmoby/buildkit:buildx-stable-1' "" 1
snap_case "two amd64 images print nothing" amd64 "$r-amd64"$'\n'"${r}2-amd64" "" 1

# --- staging-versions.sh: only versions whose tags are all staging tags are selected -----------------------------
staging_case() { # name, versions JSON, expected ids (space separated)
  local got
  got=$(printf '%s' "$2" | "$here/staging-versions.sh" | tr '\n' ' ' | sed 's/ $//')
  if [[ "$got" == "$3" ]]; then ok "staging-versions: $1"; else bad "staging-versions: $1 (got '$got', want '$3')"; fi
}
ver() { printf '{"id":%s,"metadata":{"container":{"tags":%s}}}' "$1" "$2"; }
staging_case "only staging tags is selected" "[$(ver 1 '["staging-1.0.0-5"]')]" "1"
staging_case "staging plus a release tag is not selected" "[$(ver 2 '["staging-1.0.0-5","v1.0.0"]')]" ""
staging_case "latest is not selected" "[$(ver 3 '["latest"]')]" ""
staging_case "staging plus latest is not selected" "[$(ver 4 '["staging-1.0.0-5","latest"]')]" ""
staging_case "untagged is not selected" "[$(ver 5 '[]')]" ""
staging_case "mixed list" "[$(ver 6 '["staging-a"]'),$(ver 7 '["v1.0.0","staging-a"]'),$(ver 8 '["staging-b","staging-c"]')]" "6 8"

# --- release-images.sh: the image reference is the name without tag plus the digest, once per digest --------------
d1=sha256:$(printf 'a%.0s' {1..64})
d2=sha256:$(printf 'b%.0s' {1..64})
img_case() { # name, artifacts JSON, expected output (empty: must fail)
  local got status=0
  printf '%s' "$2" > "$work/artifacts.json"
  got=$("$here/release-images.sh" "$work/artifacts.json" 2>/dev/null) || status=$?
  if [[ -z "$3" ]]; then
    [[ "$status" != 0 ]] && ok "release-images: $1 refused" || bad "release-images: $1 accepted ($got)"
  else
    [[ "$status" == 0 && "$got" == "$3" ]] && ok "release-images: $1" || bad "release-images: $1 (got '$got', want '$3')"
  fi
}
dock() { printf '{"type":"Docker Image","name":"%s","extra":{"Digest":"%s"}}' "$1" "$2"; }
n=ghcr.io/blackbirdworks/semaffore
img_case "one digest behind three tags" "[$(dock "$n:staging-1" $d1),$(dock "$n:v1.0.0" $d1),$(dock "$n:latest" $d1)]" "[{\"name\":\"$n\",\"digest\":\"$d1\"}]"
img_case "two digests stay two entries" "[$(dock "$n:a" $d1),$(dock "$n:b" $d2)]" "[{\"name\":\"$n\",\"digest\":\"$d1\"},{\"name\":\"$n\",\"digest\":\"$d2\"}]"
img_case "no image" '[{"type":"Archive","name":"x.tar.gz"}]' ""
img_case "digest missing" "[$(dock "$n:a" "")]" ""
img_case "digest not sha256" "[$(dock "$n:a" sha1:abc)]" ""

# --- release-plan.sh: scratch repositories -----------------------------------------------------------------------
git_q() { git -c user.name=t -c user.email=t@example.invalid -c commit.gpgsign=false -c tag.gpgsign=false "$@"; }

# A repository whose main has one commit and the tags $2 (space separated, created in the given order); origin is a bare
# copy and the clone has refs/remotes/origin/main, as the checkout of the workflow (full history) has.
make_repo() { # dir, tags
  local dir=$1 origin="$1.origin" t
  git_q init -q -b main "$origin.src"
  git_q -C "$origin.src" commit -q --allow-empty -m one
  for t in $2; do git_q -C "$origin.src" tag "$t"; done
  git_q clone -q --bare "$origin.src" "$origin"
  git_q clone -q "$origin" "$dir"
  git_q -C "$dir" fetch -q --tags origin
}

plan_case() { # name, expected (ok|fail), dir, ref, dry_run, bump
  local dir=$3 out
  out=$(mktemp -p "$work")
  if (cd "$dir" && EVENT_NAME=workflow_dispatch REF=$4 INPUT_DRY_RUN=$5 INPUT_BUMP=$6 GITHUB_OUTPUT="$out" "$here/release-plan.sh" > "$out.log" 2>&1); then
    [[ "$2" == ok ]] && ok "plan: $1" || bad "plan: $1 (accepted, wanted a refusal)"
  else
    [[ "$2" == fail ]] && ok "plan: $1" || { bad "plan: $1 (refused: $(tail -n 1 "$out.log"))"; }
  fi
  PLAN_OUT=$out
}
want_output() { # name, key=value
  if grep -qx "$2" "$PLAN_OUT"; then ok "plan: $1 ($2)"; else bad "plan: $1 (missing $2 in: $(tr '\n' ' ' < "$PLAN_OUT"))"; fi
}
bump_case() { # name, tags, bump, expected tag
  make_repo "$work/b$((++nrepo))" "$2"
  plan_case "$1" ok "$work/b$nrepo" refs/heads/main false "$3"
  want_output "$1" "tag=$4"
  want_output "$1" "version=${4#v}"
}
nrepo=0

bump_case "first release, patch" "" patch v0.1.0
bump_case "first release, minor" "" minor v0.1.0
bump_case "first release, major" "" major v0.1.0
bump_case "patch" "v1.2.3" patch v1.2.4
bump_case "minor resets the patch" "v1.2.3" minor v1.3.0
bump_case "major resets minor and patch" "v1.2.3" major v2.0.0
bump_case "tag list unsorted" "v0.9.0 v0.10.0 v0.2.0" patch v0.10.1
bump_case "numbers, not text" "v1.9.0 v1.10.0" minor v1.11.0
bump_case "pre-release tags are ignored" "v1.0.0 v1.1.0-rc.1 v2.0.0-beta.3" patch v1.0.1
bump_case "only pre-release tags: first release" "v0.3.0-rc.1" minor v0.1.0
bump_case "other tags are ignored" "nightly foo v1.0.0 vx" minor v1.1.0

make_repo "$work/r1" ""
plan_case "dry run from a side branch" ok "$work/r1" refs/heads/feature true patch
want_output "dry run" dry-run=true
want_output "dry run" create-tag=false
plan_case "release creates the tag" ok "$work/r1" refs/heads/main false patch
want_output "release" dry-run=false
want_output "release" create-tag=true
plan_case "release from a side branch" fail "$work/r1" refs/heads/feature false patch
plan_case "release from a tag ref" fail "$work/r1" refs/tags/v0.1.0 false patch
plan_case "bump omitted is a patch, dry run" ok "$work/r1" refs/heads/main true ""
plan_case "unknown bump" fail "$work/r1" refs/heads/main true huge
plan_case "bump with a shell word" fail "$work/r1" refs/heads/main true 'patch; id'
out=$(mktemp -p "$work")
if (cd "$work/r1" && EVENT_NAME=push REF=refs/tags/v0.1.0 INPUT_DRY_RUN=false INPUT_BUMP=patch GITHUB_OUTPUT="$out" "$here/release-plan.sh" > /dev/null 2>&1); then
  bad "plan: pushed tag event accepted"
else
  ok "plan: pushed tag event refused"
fi

# A commit that is not on main.
git_q -C "$work/r1" checkout -q -b side
git_q -C "$work/r1" commit -q --allow-empty -m side
plan_case "commit not on main" fail "$work/r1" refs/heads/main false patch
plan_case "commit not on main, dry run" ok "$work/r1" refs/heads/side true patch

echo "$pass passed, $failed failed"
[[ "$failed" -eq 0 ]]
