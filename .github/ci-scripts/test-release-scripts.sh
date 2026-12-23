#!/usr/bin/env bash
# Tests of release-plan.sh, image-tags.sh and the other release scripts against scratch data: scratch git repositories and fake lists of existing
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

only_case() { # name, versions JSON, staging tag, expected ids
  local got
  got=$(printf '%s' "$2" | "$here/staging-versions.sh" "$3" | tr '\n' ' ' | sed 's/ $//')
  if [[ "$got" == "$4" ]]; then ok "staging-versions: $1"; else bad "staging-versions: $1 (got '$got', want '$4')"; fi
}
only_case "the run's staging tag only" "[$(ver 1 '["staging-1.0.0-5"]'),$(ver 2 '["staging-1.0.0-6"]')]" staging-1.0.0-5 "1"
only_case "a version tag next to the staging tag is never selected" "[$(ver 1 '["staging-1.0.0-5","v1.0.0"]'),$(ver 2 '["staging-1.0.0-5","latest"]')]" staging-1.0.0-5 ""
only_case "another staging tag in the same version is not selected" "[$(ver 1 '["staging-1.0.0-5","staging-1.0.0-6"]')]" staging-1.0.0-5 ""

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

# A repository whose main has two commits and the tags $2 (space separated, created in the given order) on the first
# one, or on the second (the head) when $3 is head; origin is a bare copy and the clone has refs/remotes/origin/main, as
# the checkout of the workflow (full history) has.
make_repo() { # dir, tags, [head]
  local dir=$1 origin="$1.origin" t
  git_q init -q -b main "$origin.src"
  git_q -C "$origin.src" commit -q --allow-empty -m one
  if [[ "${3:-}" != head ]]; then for t in $2; do git_q -C "$origin.src" tag "$t"; done; fi
  git_q -C "$origin.src" commit -q --allow-empty -m two
  if [[ "${3:-}" == head ]]; then for t in $2; do git_q -C "$origin.src" tag "$t"; done; fi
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

# A repeated run: the highest stable tag is on the commit being released, so that tag is the version and nothing is tagged.
repeat_case() { # name, tags on the head, bump, expected tag, expected create-tag
  make_repo "$work/p$((++nrepo))" "$2" head
  plan_case "$1" ok "$work/p$nrepo" refs/heads/main false "$3"
  want_output "$1" "tag=$4"
  want_output "$1" "create-tag=$5"
}
repeat_case "repeat: the tag is on this commit, patch" "v1.2.3" patch v1.2.3 false
repeat_case "repeat: the tag is on this commit, major" "v1.2.3" major v1.2.3 false
repeat_case "repeat: a pre-release tag on the head is ignored" "v1.2.3-rc.1" patch v0.1.0 true
make_repo "$work/p$((++nrepo))" "v1.2.2 v1.2.3" head
plan_case "repeat: dry run keeps the tag too" ok "$work/p$nrepo" refs/heads/feature true patch
want_output "repeat dry run" tag=v1.2.3
want_output "repeat dry run" create-tag=false
# The tag of an earlier commit is only the base of the next version (bump_case rows above); a lower tag on the head is not
# the highest one.
make_repo "$work/p$((++nrepo))" "v1.2.3" head
git_q -C "$work/p$nrepo" tag v1.9.0 HEAD~1
plan_case "repeat: the highest tag is on another commit" ok "$work/p$nrepo" refs/heads/main false patch
want_output "highest tag elsewhere" tag=v1.9.1
want_output "highest tag elsewhere" create-tag=true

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

# --- verify-image.sh, verify-archives.sh and check-version.sh: a fake docker, no registry, nothing is run ------------
mkdir -p "$work/fakebin"
cat > "$work/fakebin/docker" <<'FAKE'
#!/usr/bin/env bash
# buildx imagetools inspect ... --raw: the index in $FAKE_INDEX. run ... --platform P ...: prints the version of P.
if [[ "$1" == buildx ]]; then cat "$FAKE_INDEX"; exit 0; fi
echo "$*" >> "$FAKE_LOG"
plat=""; ref=""
while [[ $# -gt 0 ]]; do [[ "$1" == --platform ]] && plat="$2"; [[ "$1" == *@sha256:* ]] && ref="$1"; shift; done
# The classic image store of the runner holds one image per reference: a second platform under the same one is refused.
if grep -qxF "$ref" "$FAKE_REFS" 2>/dev/null; then
  echo "docker: cannot overwrite digest ${ref#*@}" >&2
  exit 125
fi
echo "$ref" >> "$FAKE_REFS"
var="FAKE_VER_${plat#linux/}"
echo "${!var}"
FAKE
chmod +x "$work/fakebin/docker"
export FAKE_LOG="$work/fake.log" FAKE_REFS="$work/fake.refs"
ref=ghcr.io/blackbirdworks/semaffore@sha256:$(printf 'c%.0s' {1..64})
# Every manifest gets its own digest (the letter by position), as in a real index.
idx() { # platforms as os/arch[/variant], space separated
  local p os arch variant out="" n=0 letters=abdefghijklm
  for p in $1; do
    IFS=/ read -r os arch variant <<< "$p"
    out+="{\"digest\":\"sha256:$(printf "${letters:$n:1}%.0s" {1..64})\",\"platform\":{\"os\":\"$os\",\"architecture\":\"$arch\"${variant:+,\"variant\":\"$variant\"}}},"
    n=$((n + 1))
  done
  printf '{"manifests":[%s]}' "${out%,}"
}
run_fake() { # name, expected (ok|fail), amd64 version, arm64 version, script and its arguments after the fake docker env
  local name=$1 expect=$2 status=0
  shift 2
  : > "$FAKE_LOG"; : > "$FAKE_REFS"
  (export DOCKER="$work/fakebin/docker" FAKE_VER_amd64=$1 FAKE_VER_arm64=$2; shift 2; "$@" > "$work/fake.out" 2>&1) || status=$?
  if [[ "$expect" == ok && "$status" == 0 ]] || [[ "$expect" == fail && "$status" != 0 ]]; then ok "$name"; else bad "$name (status $status: $(tail -n 1 "$work/fake.out"))"; fi
}
check_case() { # name, expected, version, output
  local status=0
  "$here/check-version.sh" "$3" "$4" > /dev/null 2>&1 || status=$?
  if [[ "$2" == ok && "$status" == 0 ]] || [[ "$2" == fail && "$status" != 0 ]]; then ok "check-version: $1"; else bad "check-version: $1 (status $status)"; fi
}
check_case "the tag version" ok 1.2.3 "semaffore 1.2.3"
check_case "the placeholder version" fail 1.2.3 "semaffore 0.1.0"
check_case "empty output" fail 1.2.3 ""
check_case "extra output" fail 1.2.3 "semaffore 1.2.3 extra"
check_case "a prefix of the version" fail 1.2.3 "semaffore 1.2.30"

vi() { # name, expected, index platforms, amd64 version, arm64 version
  idx "$3" > "$work/index.json"
  FAKE_INDEX="$work/index.json" run_fake "verify-image: $1" "$2" "$4" "$5" "$here/verify-image.sh" "$ref" 1.2.3
}
vi "both platforms report the tag" ok "linux/amd64 linux/arm64" "semaffore 1.2.3" "semaffore 1.2.3"
vi "arm64 reports another version" fail "linux/amd64 linux/arm64" "semaffore 1.2.3" "semaffore 0.1.0"
vi "amd64 reports another version" fail "linux/amd64 linux/arm64" "semaffore 0.1.0" "semaffore 1.2.3"
vi "arm64 missing from the index" fail "linux/amd64" "semaffore 1.2.3" "semaffore 1.2.3"
vi "amd64 missing from the index" fail "linux/arm64" "semaffore 1.2.3" "semaffore 1.2.3"
vi "an extra platform" fail "linux/amd64 linux/arm64 linux/arm/v7" "semaffore 1.2.3" "semaffore 1.2.3"
vi "an extra os" fail "linux/amd64 linux/arm64 windows/amd64" "semaffore 1.2.3" "semaffore 1.2.3"
vi "attestation entries (unknown/unknown) are ignored" ok "linux/amd64 linux/arm64 unknown/unknown" "semaffore 1.2.3" "semaffore 1.2.3"
printf '{}' > "$work/index.json"
FAKE_INDEX="$work/index.json" run_fake "verify-image: no manifest list" fail "semaffore 1.2.3" "semaffore 1.2.3" "$here/verify-image.sh" "$ref" 1.2.3
idx "linux/amd64 linux/arm64" > "$work/index.json"
FAKE_INDEX="$work/index.json" run_fake "verify-image: both are run" ok "semaffore 1.2.3" "semaffore 1.2.3" "$here/verify-image.sh" "$ref" 1.2.3
if grep -q -- '--platform linux/arm64' "$FAKE_LOG" && grep -q -- '--platform linux/amd64' "$FAKE_LOG"; then ok "verify-image: runs amd64 and arm64"; else bad "verify-image: a platform was not run"; fi

# Real shape of an index: amd64, arm64 and two attestation manifests (unknown/unknown). Digests: amd64 a, arm64 b,
# attestations d and e. Each platform must be run by ITS digest, the index digest (c) never, nothing twice.
idx "linux/amd64 linux/arm64 unknown/unknown unknown/unknown" > "$work/index.json"
FAKE_INDEX="$work/index.json" run_fake "verify-image: index with attestations, per-platform digests" ok "semaffore 1.2.3" "semaffore 1.2.3" "$here/verify-image.sh" "$ref" 1.2.3
amd=ghcr.io/blackbirdworks/semaffore@sha256:$(printf 'a%.0s' {1..64}); arm=ghcr.io/blackbirdworks/semaffore@sha256:$(printf 'b%.0s' {1..64})
if grep -qxF "$amd" "$FAKE_REFS" && grep -qxF "$arm" "$FAKE_REFS" && [[ "$(wc -l < "$FAKE_REFS")" -eq 2 ]]; then ok "verify-image: each platform is run by its own manifest digest"; else bad "verify-image: wrong references run: $(tr '\n' ' ' < "$FAKE_REFS")"; fi
if grep -qF "$ref" "$FAKE_REFS"; then bad "verify-image: the index digest was run"; else ok "verify-image: the index digest is never run"; fi
pairing() { # label: every run of a platform used that platform's own digest, never the other one
  if grep -F -- '--platform linux/amd64' "$FAKE_LOG" | grep -qF "$amd" && grep -F -- '--platform linux/arm64' "$FAKE_LOG" | grep -qF "$arm" \
    && ! grep -F -- '--platform linux/amd64' "$FAKE_LOG" | grep -qF "$arm" && ! grep -F -- '--platform linux/arm64' "$FAKE_LOG" | grep -qF "$amd"; then
    ok "$1: amd64 runs the amd64 digest and arm64 the arm64 digest"; else bad "$1: a platform was run with the other platform's digest"; fi
}
pairing "verify-image"
# The old form (two runs by the index digest) is refused by the fake with the real error text.
: > "$FAKE_REFS"
DOCKER="$work/fakebin/docker" FAKE_VER_amd64=x FAKE_VER_arm64=x "$work/fakebin/docker" run --rm --platform linux/amd64 "$ref" --version > /dev/null
if err=$(DOCKER="$work/fakebin/docker" FAKE_VER_amd64=x FAKE_VER_arm64=x "$work/fakebin/docker" run --rm --platform linux/arm64 "$ref" --version 2>&1) \
  || [[ "$err" != "docker: cannot overwrite digest sha256:$(printf 'c%.0s' {1..64})" ]]; then bad "verify-image: the old form was not refused ($err)"; else ok "verify-image: the old form (index digest twice) fails with 'cannot overwrite digest'"; fi
FAKE_INDEX="$work/index.json" run_fake "verify-image: arm64 version mismatch with per-platform digests" fail "semaffore 1.2.3" "semaffore 0.1.0" "$here/verify-image.sh" "$ref" 1.2.3
idx "linux/amd64 linux/arm64 unknown/unknown unknown/unknown" > "$work/index.json"
FAKE_INDEX="$work/index.json" run_fake "platform-digest: amd64" ok "" "" "$here/platform-digest.sh" "$ref" linux/amd64
got=$(FAKE_INDEX="$work/index.json" DOCKER="$work/fakebin/docker" "$here/platform-digest.sh" "$ref" linux/arm64)
[[ "$got" == "$arm" ]] && ok "platform-digest: arm64 resolves to its own manifest, not an attestation" || bad "platform-digest: arm64 got '$got'"
idx "linux/amd64 unknown/unknown" > "$work/index.json"
if msg=$(FAKE_INDEX="$work/index.json" DOCKER="$work/fakebin/docker" "$here/platform-digest.sh" "$ref" linux/arm64 2>&1); then bad "platform-digest: missing platform accepted"; elif [[ "$msg" == *"no single manifest for linux/arm64"* ]]; then ok "platform-digest: missing platform fails with a clear message"; else bad "platform-digest: unclear message '$msg'"; fi
mkarchive() { # dir, name, files (space separated, relative paths)
  mkdir -p "$1" "$work/a.src"
  rm -rf "$work/a.src" && mkdir -p "$work/a.src"
  local f
  for f in $3; do mkdir -p "$work/a.src/$(dirname "$f")"; printf 'x' > "$work/a.src/$f"; done
  tar -czf "$1/$2" -C "$work/a.src" .
}
va() { # name, expected, dir, amd64 version, arm64 version
  run_fake "verify-archives: $1" "$2" "$4" "$5" "$here/verify-archives.sh" "$3" "$ref" 1.2.3
}
good="semaffore_1.2.3_Linux_x86_64.tar.gz"; goodarm="semaffore_1.2.3_Linux_arm64.tar.gz"
mkarchive "$work/ar1" $good "semaffore LICENSE"; mkarchive "$work/ar1" $goodarm "semaffore LICENSE"
idx "linux/amd64 linux/arm64 unknown/unknown unknown/unknown" > "$work/index.json"; export FAKE_INDEX="$work/index.json"
va "both archives report the tag" ok "$work/ar1" "semaffore 1.2.3" "semaffore 1.2.3"
if grep -q -- '--platform linux/arm64 --entrypoint /archive/' "$FAKE_LOG" && grep -q -- '--platform linux/amd64 --entrypoint /archive/' "$FAKE_LOG"; then ok "verify-archives: runs both binaries"; else bad "verify-archives: a binary was not run"; fi
idx "linux/amd64 linux/arm64 unknown/unknown unknown/unknown" > "$work/index.json"
FAKE_INDEX="$work/index.json" run_fake "verify-archives: per-platform digests accepted by the one-image-per-reference store" ok "semaffore 1.2.3" "semaffore 1.2.3" "$here/verify-archives.sh" "$work/ar1" "$ref" 1.2.3
if grep -qxF "$amd" "$FAKE_REFS" && grep -qxF "$arm" "$FAKE_REFS" && ! grep -qF "$ref" "$FAKE_REFS"; then ok "verify-archives: binaries run in the image of their platform's own digest"; else bad "verify-archives: wrong references run"; fi
pairing "verify-archives"

va "the arm64 binary reports another version" fail "$work/ar1" "semaffore 1.2.3" "semaffore 0.1.0"
va "the amd64 binary reports another version" fail "$work/ar1" "semaffore 0.1.0" "semaffore 1.2.3"
mkarchive "$work/ar2" $good "semaffore"
va "the arm64 archive is missing" fail "$work/ar2" "semaffore 1.2.3" "semaffore 1.2.3"
mkarchive "$work/ar3" $good "semaffore"; mkarchive "$work/ar3" $goodarm "semaffore"; mkarchive "$work/ar3" "semaffore_1.2.3_Linux_riscv64.tar.gz" "semaffore"
va "an unexpected archive" fail "$work/ar3" "semaffore 1.2.3" "semaffore 1.2.3"
mkarchive "$work/ar4" $good "semaffore"; mkarchive "$work/ar4" $goodarm "LICENSE"
va "an archive without the binary" fail "$work/ar4" "semaffore 1.2.3" "semaffore 1.2.3"
mkarchive "$work/ar5" $good "semaffore"; mkarchive "$work/ar5" $goodarm "semaffore"; mkarchive "$work/ar5" "semaffore_9_Linux_arm64.tar.gz" "semaffore"
va "two archives for one platform" fail "$work/ar5" "semaffore 1.2.3" "semaffore 1.2.3"
mkdir -p "$work/ar6"
va "no archive" fail "$work/ar6" "semaffore 1.2.3" "semaffore 1.2.3"

# --- cleanup-staging.sh, create-tag.sh and release-outcome.sh: a fake gh, no network, nothing is written ----------
# The fake gh answers from files in $FAKE_GH_DIR: <name>.out (stdout), <name>.err (stderr), <name>.rc (status, default 0).
# Names: list (GET .../versions), del (DELETE .../versions/<id>), pkg (DELETE the package), tagobj (POST git/tags),
# del<id> (one version, before del), mkref (POST git/refs), getref (GET git/ref/tags/<tag>), gettag (GET git/tags/<sha>). Every call is logged.
cat > "$work/fakebin/gh" <<'FAKE'
#!/usr/bin/env bash
method=GET endpoint=""
args=("$@"); i=1
while [[ $i -lt ${#args[@]} ]]; do
  a=${args[$i]}
  case "$a" in
    -X) i=$((i + 1)); method=${args[$i]} ;;
    -f | -F | -H | --jq) [[ "$a" == -f || "$a" == -F ]] && [[ "$method" == GET ]] && method=POST; i=$((i + 1)) ;;
    -*) ;;
    *) [[ -z "$endpoint" ]] && endpoint=$a ;;
  esac
  i=$((i + 1))
done
case "$method $endpoint" in
  "GET "*/versions) name=list ;;
  "DELETE "*/versions/*) name=del; id=${endpoint##*/}; compgen -G "$FAKE_GH_DIR/del$id.*" > /dev/null && name=del$id ;;
  "DELETE "*/packages/container/*) name=pkg ;;
  "POST "*/git/tags) name=tagobj ;;
  "POST "*/git/refs) name=mkref ;;
  "GET "*/git/ref/tags/*) name=getref ;;
  "GET "*/git/tags/*) name=gettag ;;
  "GET /orgs/"*) name=org ;;
  *) echo "fake gh: unexpected call $method $endpoint" >&2; exit 99 ;;
esac
echo "$method $endpoint" >> "$FAKE_GH_DIR/calls"
[[ -f "$FAKE_GH_DIR/$name.out" ]] && cat "$FAKE_GH_DIR/$name.out"
[[ -f "$FAKE_GH_DIR/$name.err" ]] && cat "$FAKE_GH_DIR/$name.err" >&2
exit "$(cat "$FAKE_GH_DIR/$name.rc" 2> /dev/null || echo 0)"
FAKE
chmod +x "$work/fakebin/gh"

gh_case() { # name, expected (ok|fail), script, then files as name=content pairs; env of the script from the caller
  local name=$1 expect=$2 script=$3 status=0 kv
  shift 3
  export FAKE_GH_DIR="$work/ghcase"
  rm -rf "$FAKE_GH_DIR"; mkdir -p "$FAKE_GH_DIR"
  for kv in "$@"; do printf '%s' "${kv#*=}" > "$FAKE_GH_DIR/${kv%%=*}"; done
  (PATH="$work/fakebin:$PATH" "$here/$script" > "$work/gh.out" 2>&1) || status=$?
  if [[ "$expect" == ok && "$status" == 0 ]] || [[ "$expect" == fail && "$status" != 0 ]]; then ok "$script: $name"; else bad "$script: $name (status $status: $(tail -n 1 "$work/gh.out"))"; fi
}
called() { grep -qx "$1" "$FAKE_GH_DIR/calls" 2> /dev/null; }
not_called() { ! called "$1"; }
check() { if "$@"; then ok "$CHECK_NAME"; else bad "$CHECK_NAME"; fi; }

export OWNER=BlackbirdWorks PACKAGE=semaffore STAGING=staging-0.1.0-7
vbase="/orgs/$OWNER/packages/container/$PACKAGE"
dg() { printf 'sha256:%064d' "$1"; }
v() { printf '{"id":%s,"name":"%s","metadata":{"container":{"tags":%s}}}' "$1" "$(dg "$1")" "$2"; }
only="[$(v 1 '["staging-0.1.0-7"]'),$(v 2 '[]'),$(v 3 '[]')]"
other="[$(v 1 '["staging-0.1.0-7"]'),$(v 4 '["v0.0.9"]')]"
nf='gh: Not Found (HTTP 404)'
last='gh: You cannot delete the last tagged version of a package. You must delete the package instead. (HTTP 400)'

gh_case "no package" ok cleanup-staging.sh 'list.out={"message":"Not Found"}' "list.err=$nf" list.rc=1
CHECK_NAME="cleanup-staging: no package deletes nothing"; check not_called "DELETE $vbase"
gh_case "404 and the owner cannot be read" fail cleanup-staging.sh 'list.out={"message":"Not Found"}' "list.err=$nf" list.rc=1 "org.err=$nf" org.rc=1
CHECK_NAME="cleanup-staging: 404 with an unreadable owner reads the owner and deletes nothing"; check called "GET /orgs/$OWNER"
gh_case "no such version" ok cleanup-staging.sh "list.out=[$(v 4 '["v0.0.9"]'),$(v 5 '["staging-0.1.0-6"]')]"
CHECK_NAME="cleanup-staging: no such version deletes nothing"; check bash -c '! grep -q DELETE "$1"' _ "$FAKE_GH_DIR/calls"
sg="sha256-$(printf '%064d' 1)"
gh_case "signature versions of the staging digest go too" ok cleanup-staging.sh "list.out=[$(v 1 '["staging-0.1.0-7"]'),$(v 8 "[\"$sg.sig\"]"),$(v 9 "[\"$sg.att\"]"),$(v 10 "[\"$sg.sig\",\"v0.0.9\"]"),$(v 11 '["sha256-'"$(printf '%064d' 2)"'.sig"]')]"
CHECK_NAME="cleanup-staging: signature versions of the digest deleted, a tagged or foreign one kept"
check bash -c 'grep -qx "DELETE '"$vbase"'/versions/8" "$1" && grep -qx "DELETE '"$vbase"'/versions/9" "$1" && grep -qx "DELETE '"$vbase"'/versions/1" "$1" && ! grep -qE "versions/(10|11)$" "$1"' _ "$FAKE_GH_DIR/calls"
gh_case "last tagged version, only signature tags besides" ok cleanup-staging.sh "list.out=[$(v 1 '["staging-0.1.0-7"]'),$(v 8 "[\"$sg.sig\"]")]" "del1.err=$last" del1.rc=1
gh_case "deleted" ok cleanup-staging.sh "list.out=$other"
CHECK_NAME="cleanup-staging: the staging version is deleted, the tagged one is not"
check bash -c 'grep -qx "DELETE '"$vbase"'/versions/1" "$1" && ! grep -q "versions/4" "$1"' _ "$FAKE_GH_DIR/calls"
gh_case "deleted from several pages" ok cleanup-staging.sh "list.out=$other$other"
gh_case "version gone on delete" ok cleanup-staging.sh "list.out=$other" "del.err=$nf" del.rc=1
gh_case "last tagged version, nothing else tagged" ok cleanup-staging.sh "list.out=$only" "del.err=$last" del.rc=1
CHECK_NAME="cleanup-staging: last tagged version deletes the package"; check called "DELETE $vbase"
gh_case "last tagged version, package delete fails" fail cleanup-staging.sh "list.out=$only" "del.err=$last" del.rc=1 "pkg.err=gh: boom (HTTP 500)" pkg.rc=1
gh_case "last tagged version, another tag exists" fail cleanup-staging.sh "list.out=$other" "del.err=$last" del.rc=1
CHECK_NAME="cleanup-staging: another tag exists, the package is kept"; check not_called "DELETE $vbase"
gh_case "other error on delete" fail cleanup-staging.sh "list.out=$other" "del.err=gh: boom (HTTP 500)" del.rc=1
gh_case "other error on list" fail cleanup-staging.sh "list.err=gh: boom (HTTP 502)" list.rc=1
gh_case "list is not JSON" fail cleanup-staging.sh "list.out=oops"

# create-tag.sh: the API calls, SHA-256 object names (64 hex) and the refusals.
export TAG=v0.1.0 REPO=BlackbirdWorks/semaffore
export COMMIT=$(printf 'a%.0s' {1..64})
tagsha=$(printf 'b%.0s' {1..64})
good=("tagobj.out={\"sha\":\"$tagsha\"}" "getref.out={\"object\":{\"type\":\"tag\",\"sha\":\"$tagsha\"}}" "gettag.out={\"object\":{\"sha\":\"$COMMIT\"}}")
gh_case "tag created" ok create-tag.sh "${good[@]}"
CHECK_NAME="create-tag: tag object then ref"; check bash -c 'grep -qx "POST repos/'"$REPO"'/git/tags" "$1" && grep -qx "POST repos/'"$REPO"'/git/refs" "$1"' _ "$FAKE_GH_DIR/calls"
gh_case "tag object refused" fail create-tag.sh "tagobj.err=gh: refusing to allow a GitHub App to create or update workflow (HTTP 403)" tagobj.rc=1
grep -q 'push the signed tag by hand' "$work/gh.out" && ok "create-tag: refusal names the fallback" || bad "create-tag: refusal without the fallback"
CHECK_NAME="create-tag: no ref after a refused tag object"; check not_called "POST repos/$REPO/git/refs"
gh_case "ref refused" fail create-tag.sh "${good[@]}" "mkref.err=gh: Reference already exists (HTTP 422)" mkref.rc=1
CHECK_NAME="create-tag: a tag that appeared during the run says to start again, not to push by hand"; check bash -c 'grep -q "appeared during the run" "$1" && ! grep -q "by hand" "$1"' _ "$work/gh.out"
gh_case "ref refused (permission)" fail create-tag.sh "${good[@]}" "mkref.err=gh: Forbidden (HTTP 403)" mkref.rc=1
CHECK_NAME="create-tag: another refusal keeps the by-hand fallback"; check grep -q "by hand" "$work/gh.out"
gh_case "no sha returned" fail create-tag.sh 'tagobj.out={}'
gh_case "the ref is another object" fail create-tag.sh "tagobj.out={\"sha\":\"$tagsha\"}" "getref.out={\"object\":{\"type\":\"commit\",\"sha\":\"$tagsha\"}}" "gettag.out={\"object\":{\"sha\":\"$COMMIT\"}}"
gh_case "the tag points elsewhere" fail create-tag.sh "tagobj.out={\"sha\":\"$tagsha\"}" "getref.out={\"object\":{\"type\":\"tag\",\"sha\":\"$tagsha\"}}" "gettag.out={\"object\":{\"sha\":\"$tagsha\"}}"
if COMMIT=nothex "$here/create-tag.sh" > /dev/null 2>&1; then bad "create-tag: bad commit accepted"; else ok "create-tag: bad commit refused"; fi

# release-outcome.sh: a real release never ends green without publishing.
outcome() { # name, expected, dry_run, then R_* assignments
  local name=$1 expect=$2 dry=$3 status=0
  shift 3
  (export DRY_RUN=$dry R_PLAN=success R_DRY_RUN_JOB=skipped R_BUILD=success R_CREATE_TAG=skipped R_RELEASE=success R_IMAGES=success R_VERIFY=success R_PUBLISH=success R_CLEANUP=skipped; [[ $# -eq 0 ]] || export "$@"; "$here/release-outcome.sh" > "$work/o.out" 2>&1) || status=$?
  if [[ "$expect" == ok && "$status" == 0 ]] || [[ "$expect" == fail && "$status" != 0 ]]; then ok "release-outcome: $name"; else bad "release-outcome: $name (status $status: $(tail -n 1 "$work/o.out"))"; fi
}
outcome "published" ok false
outcome "published after a created tag" ok false R_CREATE_TAG=success
outcome "images skipped by a condition, nothing failed (the bug of run 50705403106)" fail false R_IMAGES=skipped R_VERIFY=skipped R_PUBLISH=skipped R_CLEANUP=success
outcome "publish skipped, nothing failed" fail false R_PUBLISH=skipped
outcome "verify failed: red for that reason" ok false R_VERIFY=failure R_PUBLISH=skipped R_CLEANUP=success
outcome "cancelled: red for that reason" ok false R_VERIFY=cancelled R_PUBLISH=skipped
outcome "create tag failed" ok false R_CREATE_TAG=failure R_RELEASE=skipped R_IMAGES=skipped R_VERIFY=skipped R_PUBLISH=skipped
outcome "cleanup failed after a published release" ok false R_CLEANUP=failure
outcome "plan skipped" fail false R_PLAN=skipped
outcome "unknown dry-run value" fail "" 
outcome "dry run that built" ok true R_DRY_RUN_JOB=success R_BUILD=skipped R_RELEASE=skipped R_IMAGES=skipped R_VERIFY=skipped R_PUBLISH=skipped
outcome "dry run that built nothing" fail true R_DRY_RUN_JOB=skipped R_BUILD=skipped R_RELEASE=skipped R_IMAGES=skipped R_VERIFY=skipped R_PUBLISH=skipped
outcome "dry run that failed" ok true R_DRY_RUN_JOB=failure R_BUILD=skipped R_RELEASE=skipped R_IMAGES=skipped R_VERIFY=skipped R_PUBLISH=skipped

# install-release-tools.sh build: the cross targets must end up installed. The fake rustup does what rustup does:
# `toolchain install` without a toolchain name installs what rust-toolchain.toml says and ignores --target.
mkdir -p "$work/tools/bin"
for tool in curl sha256sum tar sudo; do printf '#!/usr/bin/env bash\nexit 0\n' > "$work/tools/bin/$tool"; done
cat > "$work/tools/bin/rustup" <<'FAKE'
#!/usr/bin/env bash
if [[ "$1 $2" == "target add" ]]; then shift 2; printf '%s\n' "$@" >> "$FAKE_TARGETS"; fi
FAKE
chmod +x "$work/tools/bin/"*
: > "$work/tools/targets"
PATH="$work/tools/bin:$PATH" FAKE_TARGETS="$work/tools/targets" "$here/install-release-tools.sh" build > "$work/tools/out" 2>&1 || true
got=$(sort "$work/tools/targets" | tr '\n' ' ')
if [[ "$got" == "aarch64-unknown-linux-gnu x86_64-unknown-linux-gnu " ]]; then
  ok "install tools: both linux targets are added"
else
  bad "install tools: both linux targets are added (got '$got')"
fi

# pgo-step.sh: an allowed failure keeps its exit status and says why in its output; so do warnings of a step that passed.
step_case() { # name, want status, want cause, shell command
  local status=0 got
  : > "$work/step.output"
  GITHUB_OUTPUT="$work/step.output" "$here/pgo-step.sh" bash -c "$4" > "$work/step.log" 2>&1 || status=$?
  got=$(sed -n 's/^cause=//p' "$work/step.output")
  if [[ "$status" == "$2" && "$got" == "$3" ]]; then ok "pgo step: $1"; else bad "pgo step: $1 (status $status, cause '$got')"; fi
}
step_case "passed, nothing to say" 0 "" "echo fine"
step_case "failed: the first error line" 101 "exit 101: error[E0463]: can't find crate" \
  "echo 'Compiling x'; echo \"error[E0463]: can't find crate\" >&2; echo 'error: could not compile'; exit 101"
step_case "failed without an error line: the last line" 1 "exit 1: the relay did not get ready" \
  "echo starting; echo 'the relay did not get ready'; echo; exit 1"
step_case "passed with PGO warnings" 0 "a: no profile; b: no binary" \
  "echo '::warning title=PGO::a: no profile'; echo '::warning title=PGO::b: no binary'"

# pgo-report.sh: names every step that failed or left a cause, for the job and for the job `outcome`.
: > "$work/report.output"
GITHUB_OUTPUT="$work/report.output" GITHUB_STEP_SUMMARY="$work/report.summary" "$here/pgo-report.sh" \
  "build it" failure "exit 101: error: x" "upload it" skipped "" "download it" failure "" "ship it" success "no profile" \
  > "$work/report.log" 2>&1 || true
want="build it: exit 101: error: x | download it: failure, see the step log | ship it: no profile"
if [[ "$(sed -n 's/^failed=//p' "$work/report.output")" == "$want" ]] &&
  grep -q '::warning title=PGO::build it: exit 101' "$work/report.log" && grep -q 'WARNING: ship it: ' "$work/report.summary"; then
  ok "pgo report: failed steps and causes, not the skipped ones"
else
  bad "pgo report ($(cat "$work/report.output"))"
fi

got=$(DRY_RUN=false R_PLAN=success R_PUBLISH=success PGO_ARM64_INSTRUMENT="build it: exit 101" "$here/release-outcome.sh" 2>&1 || true)
if [[ "$got" == *"::warning title=PGO::arm64 instrumented build: build it: exit 101"* && "$got" == *published* ]]; then
  ok "release-outcome: a PGO cause is a warning and does not fail the run"
else
  bad "release-outcome: PGO cause ($got)"
fi

# pgo-train.sh adopt: an optimised binary replaces the plain one; a missing one leaves it and is said loudly.
mkdir -p "$work/pgo/pre/a" "$work/pgo/pre/b" "$work/pgo/opt/a"
echo plain > "$work/pgo/pre/a/semaffore"; echo plain > "$work/pgo/pre/b/semaffore"; echo fast > "$work/pgo/opt/a/semaffore"
if GITHUB_STEP_SUMMARY="$work/pgo/summary" "$here/pgo-train.sh" adopt "$work/pgo/opt" "$work/pgo/pre" > "$work/pgo/out" 2>&1 &&
  [[ "$(cat "$work/pgo/pre/a/semaffore")" == fast && "$(cat "$work/pgo/pre/b/semaffore")" == plain && -x "$work/pgo/pre/a/semaffore" ]] &&
  grep -q '::warning .*b: no optimised binary, the PLAIN build ships' "$work/pgo/out" &&
  grep -q 'WARNING: b: ' "$work/pgo/summary"; then
  ok "pgo adopt: optimised where there is one, plain and loud otherwise"
else
  bad "pgo adopt ($(tail -n 1 "$work/pgo/out"))"
fi

# pgo-train.sh adopt-checked: the cross-built arm64 binary replaces the plain one only when its check succeeded.
checked_case() { # name, check outcome, expected shipped arm64 binary (fast|plain)
  local dir="$work/checked" arm=aarch64-unknown-linux-gnu x86=x86_64-unknown-linux-gnu got
  rm -rf "$dir"
  mkdir -p "$dir/pre/$arm" "$dir/pre/$x86" "$dir/opt/$arm"
  echo plain > "$dir/pre/$arm/semaffore"; echo amd > "$dir/pre/$x86/semaffore"; echo fast > "$dir/opt/$arm/semaffore"
  GITHUB_STEP_SUMMARY="$dir/summary" "$here/pgo-train.sh" adopt-checked "$2" "$dir/opt" "$dir/pre" > "$dir/out" 2>&1 || true
  got=$(cat "$dir/pre/$arm/semaffore")
  local loud=no
  if grep -q "::warning .*$arm: .*the PLAIN build ships" "$dir/out" && grep -q "WARNING: $arm: " "$dir/summary"; then loud=yes; fi
  if ! grep -q '::warning' "$dir/out"; then loud=none; fi
  local want=yes
  [[ "$3" != fast ]] || want=none
  # amd64 is not this step's business: untouched and no warning about it
  if [[ "$got" == "$3" && "$loud" == "$want" && "$(cat "$dir/pre/$x86/semaffore")" == amd ]] && ! grep -q "$x86" "$dir/out"; then
    ok "pgo checked: $1"
  else
    bad "pgo checked: $1 (shipped '$got': $(tail -n 1 "$dir/out"))"
  fi
}
checked_case "check passed, the optimised binary ships" success fast
checked_case "check failed, the plain binary ships, loud" failure plain
checked_case "check skipped, the plain binary ships, loud" skipped plain
checked_case "check job never ran, the plain binary ships, loud" "" plain

# pgo-train.sh optimize: the profile has to apply. A fake cargo builds a file and warns about $FAKE_MISSING workspace
# functions without a record, in the words of the compiler; aarch64 is not this host, so nothing is run.
mkdir -p "$work/gate/bin" "$work/gate/pre/aarch64-unknown-linux-gnu"
cat > "$work/gate/bin/rustc" <<'FAKE'
#!/usr/bin/env bash
echo 'host: x86_64-unknown-linux-gnu'
FAKE
cat > "$work/gate/bin/cargo" <<'FAKE'
#!/usr/bin/env bash
mkdir -p "$CARGO_TARGET_DIR/aarch64-unknown-linux-gnu/release"
echo fast > "$CARGO_TARGET_DIR/aarch64-unknown-linux-gnu/release/semaffore"
for ((i = 0; i < FAKE_MISSING; i++)); do
  echo "warning: semaffore.1-cgu.0: no profile data available for function _RNvC9semaffore4f$i Hash = 1 up to 0 count discarded" >&2
done
FAKE
chmod +x "$work/gate/bin/rustc" "$work/gate/bin/cargo"
echo data > "$work/gate/p.profdata"
gate_case() { # name, missing functions, what ships
  local opt="$work/gate/opt-$2" pre="$work/gate/pre"
  echo plain > "$pre/aarch64-unknown-linux-gnu/semaffore"
  PATH="$work/gate/bin:$PATH" FAKE_MISSING=$2 CARGO_TARGET_DIR="$work/gate/target" GITHUB_STEP_SUMMARY="$work/gate/summary" \
    "$here/pgo-train.sh" optimize aarch64-unknown-linux-gnu.2.36 "$work/gate/p.profdata" "$opt/aarch64-unknown-linux-gnu/semaffore" > "$work/gate/out" 2>&1 || true
  GITHUB_STEP_SUMMARY="$work/gate/summary" "$here/pgo-train.sh" adopt "$opt" "$pre" >> "$work/gate/out" 2>&1 || true
  local got
  got=$(cat "$pre/aarch64-unknown-linux-gnu/semaffore")
  if [[ "$got" == "$3" ]] && { [[ "$3" == fast ]] || grep -q '::warning .*the PLAIN build ships' "$work/gate/out"; }; then
    ok "pgo gate: $1"
  else
    bad "pgo gate: $1 (shipped '$got': $(tail -n 1 "$work/gate/out"))"
  fi
}
gate_case "a profile that matches ships optimised" 0 fast
gate_case "a profile that does not match ships plain, with a warning" 5000 plain

# pgo-train.sh ship: each platform's optimised binary is taken on its own, amd64 before arm64 starts. Fake cargo, rustc,
# python3 and llvm-profdata; the fake cargo fails the optimised build of $FAKE_FAIL, and at the arm64 one it notes what
# amd64 holds by then.
mkdir -p "$work/ship/bin" "$work/ship/sysroot/lib/rustlib/x86_64-unknown-linux-gnu/bin"
cat > "$work/ship/bin/rustc" <<'FAKE'
#!/usr/bin/env bash
if [[ "$1" == --print ]]; then echo "$FAKE_SYSROOT"; else echo 'host: x86_64-unknown-linux-gnu'; fi
FAKE
cat > "$work/ship/bin/cargo" <<'FAKE'
#!/usr/bin/env bash
triple=
while (($#)); do
  if [[ "$1" == --target ]]; then triple="${2%%.*}"; fi
  shift
done
[[ -n "$triple" ]] || exit 0
if [[ "${RUSTFLAGS:-}" == *profile-use* ]]; then
  if [[ "$triple" == aarch64-* ]]; then cp "$FAKE_PRE/x86_64-unknown-linux-gnu/semaffore" "$FAKE_PRE/../at-arm64"; fi
  if [[ "$triple" == "$FAKE_FAIL" ]]; then exit 1; fi
fi
mkdir -p "$CARGO_TARGET_DIR/$triple/release"
echo fast > "$CARGO_TARGET_DIR/$triple/release/semaffore"
FAKE
cat > "$work/ship/bin/python3" <<'FAKE'
#!/usr/bin/env bash
if [[ -n "${LLVM_PROFILE_FILE:-}" ]]; then
  mkdir -p "$(dirname "$LLVM_PROFILE_FILE")"
  echo raw > "$(dirname "$LLVM_PROFILE_FILE")/x.profraw"
fi
FAKE
cat > "$work/ship/sysroot/lib/rustlib/x86_64-unknown-linux-gnu/bin/llvm-profdata" <<'FAKE'
#!/usr/bin/env bash
echo data > "$3"
FAKE
chmod +x "$work/ship/bin/"* "$work/ship/sysroot/lib/rustlib/x86_64-unknown-linux-gnu/bin/llvm-profdata"
ship_case() { # name, failing triple, shipped amd64, arm64 waiting for its check (fast|none), amd64 when arm64 is built
  local dir="$work/ship/case" arm=aarch64-unknown-linux-gnu x86=x86_64-unknown-linux-gnu amd held=none seen loud=yes
  rm -rf "$dir"
  mkdir -p "$dir/pre/$x86" "$dir/pre/$arm" "$dir/arm-raw"
  echo plain > "$dir/pre/$x86/semaffore"; echo plain > "$dir/pre/$arm/semaffore"; echo raw > "$dir/arm-raw/a.profraw"
  PATH="$work/ship/bin:$PATH" FAKE_FAIL="$2" FAKE_PRE="$dir/pre" FAKE_SYSROOT="$work/ship/sysroot" \
    CARGO_TARGET_DIR="$dir/target" GITHUB_STEP_SUMMARY="$dir/summary" \
    "$here/pgo-train.sh" ship "$dir/arm-raw" "$dir/pre" "$dir/unchecked" "$dir/aside" > "$dir/out" 2>&1 || true
  amd=$(cat "$dir/pre/$x86/semaffore")
  if [[ -s "$dir/unchecked/$arm/semaffore" ]]; then held=$(cat "$dir/unchecked/$arm/semaffore"); fi
  seen=$(cat "$dir/at-arm64" 2> /dev/null || echo missing)
  if [[ -n "$2" ]] && ! grep -q "::warning .*$2: the profile-optimised build failed" "$dir/out"; then loud=no; fi
  if [[ "$amd $held $seen $loud" == "$3 $4 $5 yes" && "$(cat "$dir/pre/$arm/semaffore")" == plain ]]; then
    ok "pgo ship: $1"
  else
    bad "pgo ship: $1 (amd64 '$amd', arm64 '$held', at arm64 '$seen', warned $loud: $(tail -n 1 "$dir/out"))"
  fi
}
ship_case "both build: amd64 ships, arm64 waits for its check" "" fast fast fast
# The plain-versus-PGO pair is a report of its own: `ship` only keeps the plain amd64 binary aside (arm64: next to the
# binary that waits for its check), `check` runs the workload once, `measure` writes the pair and never fails.
cat > "$work/ship/bin/python3" <<'FAKE'
#!/usr/bin/env bash
if [[ -n "${LLVM_PROFILE_FILE:-}" ]]; then
  mkdir -p "$(dirname "$LLVM_PROFILE_FILE")"
  echo raw > "$(dirname "$LLVM_PROFILE_FILE")/x.profraw"
fi
# the third argument is the relay binary; its content says which build it is
if [[ -n "${FAKE_CALLS:-}" ]]; then cat "$3" >> "$FAKE_CALLS"; fi
if [[ "$(cat "$3")" == broken ]]; then echo "the relay did not get ready" >&2; exit 1; fi
echo "single plain: 20000 x 200, $(cat "$3") req/s"
FAKE
x86=x86_64-unknown-linux-gnu arm=aarch64-unknown-linux-gnu
ship_case "with a workload that says its numbers" "" fast fast fast
if ! grep -q 'plain: single plain' "$work/ship/case/summary" && [[ "$(cat "$work/ship/case/aside/$x86/semaffore-plain")" == plain &&
  "$(cat "$work/ship/case/unchecked/$arm/semaffore-plain")" == plain ]]; then
  ok "pgo ship: measures nothing, keeps both plain binaries for the measure steps"
else
  bad "pgo ship: measures nothing, keeps both plain binaries ($(cat "$work/ship/case/summary"))"
fi
: > "$work/ship/calls"
PATH="$work/ship/bin:$PATH" FAKE_CALLS="$work/ship/calls" GITHUB_STEP_SUMMARY="$work/ship/summary" "$here/pgo-train.sh" check \
  "$work/ship/case/unchecked/$arm/semaffore" "$work/ship/case/unchecked/$arm/semaffore-plain" > "$work/ship/out" 2>&1 || true
if [[ "$(cat "$work/ship/calls")" == fast ]]; then
  ok "pgo check: runs the workload once, no measuring under its time limit"
else
  bad "pgo check: runs the workload once (ran: $(tr '\n' ' ' < "$work/ship/calls"))"
fi
measure_case() { # name, plain content, expected summary pattern, expected output pattern
  local dir="$work/measure" status=0
  rm -rf "$dir"
  mkdir -p "$dir"
  [[ -z "$2" ]] || echo "$2" > "$dir/plain"
  echo fast > "$dir/pgo"
  PATH="$work/ship/bin:$PATH" GITHUB_STEP_SUMMARY="$dir/summary" "$here/pgo-train.sh" measure "$dir/plain" "$dir/pgo" \
    > "$dir/out" 2>&1 || status=$?
  if [[ "$status" == 0 ]] && grep -q "$3" "$dir/summary" && grep -q "$4" "$dir/out" && ! grep -q '::warning' "$dir/out"; then
    ok "pgo measure: $1"
  else
    bad "pgo measure: $1 (status $status: $(cat "$dir/summary" 2> /dev/null))"
  fi
}
measure_case "writes the plain numbers" plain 'plain: single plain: .* plain req/s' 'PGO: single plain'
measure_case "writes the PGO numbers" plain 'PGO: single plain: .* fast req/s' 'plain: single plain'
measure_case "a failed workload shows its output and fails nothing" broken 'plain: not measured' '^the relay did not get ready'
measure_case "no plain binary, nothing to compare" "" 'not measured, there is no pair' 'not measured'

# A failure that `ship` catches still names its reason, in the warning and so in the cause of the step.
reason_case() { # name, cargo error line (empty: none), python output (empty: passes), expected reason
  local dir="$work/reason" got
  rm -rf "$dir"
  mkdir -p "$dir/bin" "$dir/pre/$x86" "$dir/pre/$arm" "$dir/arm-raw"
  cp "$work/ship/bin/rustc" "$work/ship/bin/python3" "$dir/bin/"
  echo plain > "$dir/pre/$x86/semaffore"; echo plain > "$dir/pre/$arm/semaffore"
  if [[ -n "$2" ]]; then
    printf '#!/usr/bin/env bash\necho Compiling >&2\necho "%s" >&2\necho "error: could not compile" >&2\nexit 101\n' "$2" > "$dir/bin/cargo"
  else
    cp "$work/ship/bin/cargo" "$dir/bin/"
  fi
  if [[ -n "$3" ]]; then printf '#!/usr/bin/env bash\necho "%s" >&2\nexit 1\n' "$3" > "$dir/bin/python3"; fi
  chmod +x "$dir/bin/"*
  PATH="$dir/bin:$PATH" FAKE_FAIL=none FAKE_PRE="$dir/pre" FAKE_SYSROOT="$work/ship/sysroot" CARGO_TARGET_DIR="$dir/target" \
    GITHUB_STEP_SUMMARY="$dir/summary" GITHUB_OUTPUT="$dir/output" \
    "$here/pgo-step.sh" "$here/pgo-train.sh" ship "$dir/arm-raw" "$dir/pre" "$dir/unchecked" "$dir/aside" > "$dir/out" 2>&1 || true
  got=$(sed -n 's/^cause=//p' "$dir/output")
  if [[ "$got" == *"$x86: the profile-optimised build failed: $4; "* ]]; then
    ok "pgo ship reason: $1"
  else
    bad "pgo ship reason: $1 (cause '$got')"
  fi
}
reason_case "the first error line" "error[E0463]: cannot find crate" "" "error[E0463]: cannot find crate"
reason_case "without an error line, the last line" "" "the relay did not get ready" "the relay did not get ready"
ship_case "arm64 fails: amd64 ships optimised, arm64 plain" aarch64-unknown-linux-gnu fast none fast
ship_case "amd64 fails: arm64 still waits for its check, amd64 plain" x86_64-unknown-linux-gnu plain fast plain

echo "$pass passed, $failed failed"
[[ "$failed" -eq 0 ]]
