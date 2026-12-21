#!/usr/bin/env bash
# Runs the binary of every release archive and compares its `--version` with the version of the release. Exactly two
# archives are expected: semaffore_*_Linux_x86_64.tar.gz and semaffore_*_Linux_arm64.tar.gz (a missing, an extra or a
# duplicated archive fails). The binary runs inside the verified image of its platform, by the digest of that platform's own manifest (entrypoint replaced, the binary
# mounted read-only), so the libc it needs is there; the arm64 one runs under QEMU (docker/setup-qemu-action).
# Usage: verify-archives.sh <dir with the archives> <image@sha256:digest> <version without the v>
# DOCKER overrides the docker command (the tests use a fake one).
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
docker="${DOCKER:-docker}"
dir="${1:?usage: verify-archives.sh <dir> <image@digest> <version>}"
ref="${2:?usage: verify-archives.sh <dir> <image@digest> <version>}"
version="${3:?usage: verify-archives.sh <dir> <image@digest> <version>}"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
seen=" "
shopt -s nullglob
for archive in "$dir"/*.tar.gz; do
  case "$archive" in
    *_Linux_x86_64.tar.gz) platform=linux/amd64 ;;
    *_Linux_arm64.tar.gz) platform=linux/arm64 ;;
    *) echo "::error::unexpected archive $(basename "$archive")" >&2; exit 1 ;;
  esac
  [[ "$seen" != *" $platform "* ]] || { echo "::error::two archives for $platform" >&2; exit 1; }
  seen+="$platform "
  dest="$work/${platform#linux/}"
  mkdir "$dest"
  tar -xzf "$archive" -C "$dest"
  mapfile -t bins < <(find "$dest" -type f -name semaffore)
  [[ "${#bins[@]}" -eq 1 ]] || { echo "::error::$(basename "$archive") holds ${#bins[@]} files named semaffore, want 1" >&2; exit 1; }
  chmod -R a+rX "$dest"
  chmod a+x "${bins[0]}"
  pref=$(DOCKER="$docker" "$here/platform-digest.sh" "$ref" "$platform") || exit 1
  got=$("$docker" run --rm --platform "$platform" --entrypoint "/archive/${bins[0]#"$dest"/}" -v "$dest:/archive:ro" "$pref" --version < /dev/null) \
    || { echo "::error::the binary of $(basename "$archive") does not run on $platform" >&2; exit 1; }
  "$here/check-version.sh" "$version" "$got" "binary of $(basename "$archive") on $platform"
done
[[ "$seen" == *" linux/amd64 "* && "$seen" == *" linux/arm64 "* ]] || { echo "::error::archives found for:$seen, want linux/amd64 and linux/arm64" >&2; exit 1; }
