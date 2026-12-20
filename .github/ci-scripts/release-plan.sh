#!/usr/bin/env bash
# Plans a run of .github/workflows/release.yaml: which version, which commit, whether to create the tag, whether it is
# a dry run. Inputs come from the environment (never interpolated into code):
#   EVENT_NAME      must be workflow_dispatch: a run is started by hand, never by a pushed tag
#   REF             github.ref (refs/heads/main)
#   INPUT_DRY_RUN   true | false
# It reads the git repository (full history, tags and origin/main) and Cargo.toml in the current directory, and
# appends dry-run=, tag=, commit= and create-tag= to $GITHUB_OUTPUT. Exit 1 with an ::error:: on a refused plan.
#
# One source of the version: `[workspace.package] version` in Cargo.toml. The tag of a release is `v` plus that version
# and is created by the run, on the commit of main that the run built. A rerun of a release whose tag already exists on
# that same commit is allowed (create-tag=false); a tag on another commit is refused. Every published tag points at a
# commit that is on main, and a non-dry run starts on refs/heads/main only.
set -euo pipefail

out="${GITHUB_OUTPUT:-/dev/null}"
summary="${GITHUB_STEP_SUMMARY:-/dev/null}"

# vMAJOR.MINOR.PATCH with an optional -alpha.N, -beta.N or -rc.N suffix. Other suffixes are refused.
release_re='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-(alpha|beta|rc)\.[0-9]+)?$'

fail() { echo "::error::$*"; exit 1; }

# The workspace version of the checked-out commit.
workspace_version() {
  sed -n '/^\[workspace\.package\]/,/^\[/{s/^version = "\(.*\)"$/\1/p}' Cargo.toml | head -1
}

[[ "${EVENT_NAME:?}" == workflow_dispatch ]] || fail "a release is started by hand (workflow_dispatch), not by $EVENT_NAME"
dry=true
[[ "${INPUT_DRY_RUN:-true}" == false ]] && dry=false
create=false
head_commit=$(git rev-parse HEAD)
version=$(workspace_version)
[[ -n "$version" ]] || fail "no [workspace.package] version in Cargo.toml"
tag="v$version"

if [[ "$dry" == false ]]; then
  # Only main may be released. The dry run is allowed from any ref so a branch can be tested.
  [[ "${REF:-}" == refs/heads/main ]] || fail "a release is cut from main only: pick main in 'Use workflow from'"
  [[ "$tag" =~ $release_re ]] || fail "$tag is not a release version (vMAJOR.MINOR.PATCH[-alpha.N|-beta.N|-rc.N])"
  # The commit must be an ancestor of (or equal to) origin/main.
  git rev-parse -q --verify refs/remotes/origin/main > /dev/null || fail "origin/main is not fetched (the checkout needs the full history)"
  git merge-base --is-ancestor "$head_commit" refs/remotes/origin/main || fail "commit $head_commit is not on main"
  if git rev-parse -q --verify "refs/tags/$tag" > /dev/null; then
    # A rerun of a release that failed after the tag was made: fine on the same commit, never on another one.
    [[ "$(git rev-parse "refs/tags/$tag^{commit}")" == "$head_commit" ]] \
      || fail "tag $tag exists on another commit: bump the version in Cargo.toml (and Cargo.lock) through a pull request first"
    echo "Tag $tag exists on this commit: rerun, the tag is kept"
  else
    create=true
  fi
fi
echo "Release version: $tag (workspace version $version)"
{
  echo "### Release plan"
  echo "- version (Cargo.toml): \`$version\`"
  echo "- tag: \`$tag\` (created by this run: \`$create\`)"
  echo "- dry run: \`$dry\`"
} >> "$summary"
{
  echo "dry-run=$dry"
  echo "tag=$tag"
  echo "commit=$head_commit"
  echo "create-tag=$create"
} >> "$out"
