#!/usr/bin/env bash
# Plans a run of .github/workflows/release.yaml: which version, which commit, whether to create the tag, whether it is
# a dry run. Inputs come from the environment (never interpolated into code):
#   EVENT_NAME      must be workflow_dispatch: a run is started by hand, never by a pushed tag
#   REF             github.ref (refs/heads/main)
#   INPUT_BUMP      major | minor | patch   (the part to increment)
#   INPUT_DRY_RUN   true | false
# It reads the tags and origin/main of the git repository in the current directory (full history) and appends
# dry-run=, tag=, version=, commit= and create-tag= to $GITHUB_OUTPUT. Exit 1 with an ::error:: on a refused plan.
#
# The version is computed from the highest STABLE vMAJOR.MINOR.PATCH tag (pre-release tags and other tags are
# ignored, the order of the tag list does not matter): major -> (X+1).0.0, minor -> X.(Y+1).0, patch -> X.Y.(Z+1).
# No stable tag yet: the first release is v0.1.0 whatever the bump. The tag is created by the run on the commit of main
# that it built; an existing tag is never moved. One exception, a repeated run: when the highest stable tag already
# points at the commit being released (a run that failed after the tag was made), that tag is the version of this run,
# nothing is tagged again (create-tag=false) and the workflow refuses it when its release is already public. A tag on
# any other commit only sets the base of the next version. The binary gets its version from the tag at build time
# (SEMAFFORE_VERSION), Cargo.toml is not the source of the release version. A non-dry run starts on refs/heads/main
# only and on a commit that is on origin/main.
set -euo pipefail

out="${GITHUB_OUTPUT:-/dev/null}"
summary="${GITHUB_STEP_SUMMARY:-/dev/null}"

# vMAJOR.MINOR.PATCH, no suffix: the workflow publishes stable releases only (pre-release tags are ignored).
release_re='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'
stable_re="$release_re"

fail() { echo "::error::$*"; exit 1; }

[[ "${EVENT_NAME:?}" == workflow_dispatch ]] || fail "a release is started by hand (workflow_dispatch), not by $EVENT_NAME"
dry=true
[[ "${INPUT_DRY_RUN:-true}" == false ]] && dry=false
create=false
head_commit=$(git rev-parse HEAD)

# Checked first, so a wrong bump is refused for the first release too.
bump="${INPUT_BUMP:-patch}"
case "$bump" in
  major | minor | patch) ;;
  *) fail "unknown bump '$bump' (major, minor or patch)" ;;
esac

# Highest stable tag; sort -V compares numbers, not text.
latest=$(git tag --list 'v*' | grep -E "$stable_re" | sort -V | tail -n 1 || true)
if [[ -z "$latest" ]]; then
  tag=v0.1.0
else
  IFS=. read -r major minor patch <<< "${latest#v}"
  case "$bump" in
    major) tag="v$((major + 1)).0.0" ;;
    minor) tag="v${major}.$((minor + 1)).0" ;;
    patch) tag="v${major}.${minor}.$((patch + 1))" ;;
  esac
fi
[[ "$tag" =~ $release_re ]] || fail "$tag is not a release version (vMAJOR.MINOR.PATCH)"
retag=false
if [[ -n "$latest" && "$(git rev-parse "refs/tags/$latest^{commit}")" == "$head_commit" ]]; then
  # A repeated run of the same commit: carry on with the tag that exists, whatever the bump.
  tag="$latest"
  retag=true
elif git rev-parse -q --verify "refs/tags/$tag" > /dev/null; then
  fail "refusing to overwrite existing tag $tag"
fi

if [[ "$dry" == false ]]; then
  # Only main may be released. The dry run is allowed from any ref so a branch can be tested.
  [[ "${REF:-}" == refs/heads/main ]] || fail "a release is cut from main only: pick main in 'Use workflow from'"
  # The commit must be an ancestor of (or equal to) origin/main.
  git rev-parse -q --verify refs/remotes/origin/main > /dev/null || fail "origin/main is not fetched (the checkout needs the full history)"
  git merge-base --is-ancestor "$head_commit" refs/remotes/origin/main || fail "commit $head_commit is not on main"
  [[ "$retag" == true ]] || create=true
fi
echo "Next version: $tag (latest stable tag: ${latest:-none}, bump: $bump)"
{
  echo "### Release plan"
  echo "- latest stable tag: \`${latest:-none}\`"
  echo "- bump: \`$bump\`"
  echo "- next version: \`$tag\` (created by this run: \`$create\`, existing tag on this commit: \`$retag\`)"
  echo "- dry run: \`$dry\`"
} >> "$summary"
{
  echo "dry-run=$dry"
  echo "tag=$tag"
  echo "version=${tag#v}"
  echo "commit=$head_commit"
  echo "create-tag=$create"
} >> "$out"
