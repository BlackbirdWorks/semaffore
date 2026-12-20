#!/usr/bin/env bash
# Image tags a verified release is allowed to set on its digest. Usage: image-tags.sh <vX.Y.Z[-pre]> [<required-tag>] < existing-tags
# Reads the tags that already exist in the registry (one per line, any junk is ignored) on standard input and prints
# the tags to create, one per line:
#   - a pre-release (a suffix such as -rc.1): its own tag only, nothing moves;
#   - a stable release: vX.Y.Z always, and then vX.Y, vX and latest, each only when this version is not older than the
#     highest stable version already behind that tag (vX.Y: the same X.Y, vX: the same X, latest: any). A moving tag
#     never goes backwards: a patch of an older line moves only its own vX.Y (and vX while it is the highest of X).
# <required-tag> (the staging tag the run just pushed) must be in the listing, else the script fails: an empty or
# wrong-but-successful registry answer must not pass for "first release".
# The tag itself counts as existing, so a rerun of a release moves the same tags again.
set -euo pipefail

tag="${1:?usage: image-tags.sh <tag> < existing-tags}"
re='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-(alpha|beta|rc)\.[0-9]+)?$'
[[ "$tag" =~ $re ]] || { echo "::error::$tag is not a release version" >&2; exit 1; }
required="${2:-}"
listing=$(cat)
if [[ -n "$required" ]] && ! grep -qxF -- "$required" <<< "$listing"; then
  echo "::error::the registry listing does not contain $required: refusing to decide the tags" >&2; exit 1
fi
echo "$tag"
if [[ "$tag" == *-* ]]; then exit 0; fi

stable='^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'
existing=$(grep -E "$stable" <<< "$listing" || true)
all=$(printf '%s\n%s\n' "$existing" "$tag" | grep -E "$stable")

highest() { sort -V | tail -n 1; }

major="${tag#v}"; major="${major%%.*}"
minor="${tag#v*.}"; minor="${minor%%.*}"

[[ "$(grep -E "^v$major\.$minor\." <<< "$all" | highest)" == "$tag" ]] && echo "v$major.$minor"
[[ "$(grep -E "^v$major\." <<< "$all" | highest)" == "$tag" ]] && echo "v$major"
[[ "$(highest <<< "$all")" == "$tag" ]] && echo latest
exit 0
