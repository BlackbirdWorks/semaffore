#!/usr/bin/env bash
# Plans a run of .github/workflows/release.yaml: which version, which commit, whether to create the tag, whether it is
# a dry run. Inputs come from the environment (never interpolated into code):
#   EVENT_NAME         push | workflow_dispatch
#   REF, REF_NAME      github.ref (refs/heads/main, refs/tags/v0.1.0), github.ref_name
#   INPUT_DRY_RUN      true | false              (workflow_dispatch)
#   INPUT_RELEASE_TAG  existing tag to re-publish, or empty (workflow_dispatch)
# It reads the git repository (full history, tags and origin/main) and Cargo.toml in the current directory, and
# appends dry-run=, tag=, commit= and create-tag= to $GITHUB_OUTPUT. Exit 1 with an ::error:: on a refused plan.
#
# One source of the version: `[workspace.package] version` in Cargo.toml. The tag of a release is `v` plus that version:
#   - a dispatch run on main creates the tag from the version of main (bump the version in a pull request first);
#   - a pushed tag, or release_tag, must equal the version of the commit it points at.
# Every published tag must point at a commit that is on main.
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

dry=true
create=false
head_commit=$(git rev-parse HEAD)
if [[ "${EVENT_NAME:?}" == push ]]; then
  dry=false
  tag="${REF_NAME:?}"
  git rev-parse -q --verify "refs/tags/$tag" > /dev/null || fail "tag $tag does not exist"
elif [[ -n "${INPUT_RELEASE_TAG:-}" ]]; then
  tag="$INPUT_RELEASE_TAG"
  [[ "${INPUT_DRY_RUN:-true}" == false ]] || fail "release_tag publishes a tag: set dry_run=false (a dry run of an existing tag is a plain dry run, leave release_tag empty)"
  dry=false
  [[ "$tag" =~ $release_re ]] || fail "$tag is not a release version (vMAJOR.MINOR.PATCH[-alpha.N|-beta.N|-rc.N])"
  git rev-parse -q --verify "refs/tags/$tag" > /dev/null || fail "tag $tag does not exist: release_tag never creates a tag"
  # The attestations record the commit of the run (OIDC claims), so the run must be made on
  # the tag itself for the provenance to name the commit that was built.
  [[ "${REF:-}" == "refs/tags/$tag" ]] || fail "release_tag needs the run to be started on the tag: gh workflow run release.yaml --ref $tag -f release_tag=$tag -f dry_run=false"
else
  [[ "${INPUT_DRY_RUN:-true}" == false ]] && dry=false
  version=$(workspace_version)
  [[ -n "$version" ]] || fail "no [workspace.package] version in Cargo.toml"
  tag="v$version"
  if [[ "$dry" == false ]]; then
    # Only main may be released. The dry run is allowed from any ref so a branch can be tested.
    [[ "${REF:-}" == refs/heads/main ]] || fail "a release is cut from main only: pick main in 'Use workflow from'"
    create=true
  fi
  if git rev-parse -q --verify "refs/tags/$tag" > /dev/null; then
    fail "refusing to overwrite existing tag $tag: bump the version in Cargo.toml (and Cargo.lock) through a pull request first"
  fi
  echo "Release version: $tag (workspace version $version)"
  {
    echo "### Release plan"
    echo "- version (Cargo.toml): \`$version\`"
    echo "- tag: \`$tag\`"
    echo "- dry run: \`$dry\`"
  } >> "$summary"
fi

if [[ "$dry" == false ]]; then
  [[ "$tag" =~ $release_re ]] || fail "$tag is not a release version (vMAJOR.MINOR.PATCH[-alpha.N|-beta.N|-rc.N])"
  version=$(workspace_version)
  # The build runs on the commit checked out here, so a tag must point at it (a pushed tag and release_tag do; a
  # dispatch run creates the tag on it).
  if [[ "$create" == false ]]; then
    [[ "$(git rev-parse "refs/tags/$tag^{commit}")" == "$head_commit" ]] || fail "tag $tag does not point at the commit of this run"
  fi
  # The tag version and the crate version are one: the binary reports the crate version.
  [[ "v$version" == "$tag" ]] || fail "tag $tag does not match the workspace version $version in Cargo.toml: bump the version through a pull request, merge it, then tag that commit"
  # A release is cut from main only: the commit must be an ancestor of (or equal to) origin/main.
  git rev-parse -q --verify refs/remotes/origin/main > /dev/null || fail "origin/main is not fetched (the checkout needs the full history)"
  git merge-base --is-ancestor "$head_commit" refs/remotes/origin/main || fail "commit $head_commit is not on main: a release tag must point at a commit of main"
fi
{
  echo "dry-run=$dry"
  echo "tag=$tag"
  echo "commit=$head_commit"
  echo "create-tag=$create"
} >> "$out"
