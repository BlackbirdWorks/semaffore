#!/usr/bin/env bash
# Prints the local snapshot image of one architecture: reads `docker image ls --format '{{.Repository}}:{{.Tag}}'` on stdin,
# $1 is the architecture (amd64, arm64). GoReleaser names a snapshot image <repo>:staging-<version>-<run>-<arch>, and the
# list is in no fixed order (newest first), so the first staging line may be the other architecture. Exactly one match is
# required; none or several fail with the candidates listed on stderr.
set -euo pipefail
arch=${1:?usage: snapshot-image.sh <amd64|arm64>}
list=$(cat)
mapfile -t found < <(grep -E "^ghcr\.io/blackbirdworks/semaffore:staging-.+-${arch}\$" <<< "$list" || true)
if ((${#found[@]} != 1)); then
  echo "::error::expected exactly one staging image for $arch, found ${#found[@]}; local images:" >&2
  echo "$list" >&2
  exit 1
fi
printf '%s\n' "${found[0]}"
