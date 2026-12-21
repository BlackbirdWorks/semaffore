#!/usr/bin/env bash
# Checks a published image index by digest: it lists exactly linux/amd64 and linux/arm64 (a missing or an extra platform
# fails; the unknown/unknown entries buildx adds for attestations are ignored), and the image of each platform, run
# by the digest of its own manifest with `--version`, reports the version of the release (check-version.sh). The other platform runs under QEMU
# (docker/setup-qemu-action).
# Usage: verify-image.sh <image@sha256:digest> <version without the v>
# DOCKER overrides the docker command (the tests use a fake one).
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
docker="${DOCKER:-docker}"
ref="${1:?usage: verify-image.sh <image@digest> <version>}"
version="${2:?usage: verify-image.sh <image@digest> <version>}"

raw=$("$docker" buildx imagetools inspect "$ref" --raw < /dev/null) || { echo "::error::cannot read the index of $ref" >&2; exit 1; }
platforms=$(jq -r '[.manifests[]?.platform
    | select(.os != "unknown" or .architecture != "unknown")
    | "\(.os)/\(.architecture)" + (if .variant then "/\(.variant)" else "" end)] | sort | .[]' <<< "$raw") \
  || { echo "::error::the index of $ref is not readable" >&2; exit 1; }
want=$'linux/amd64\nlinux/arm64'
if [[ "$platforms" != "$want" ]]; then
  echo "::error::$ref lists '$(tr '\n' ' ' <<< "$platforms" | sed 's/ $//')', want exactly 'linux/amd64 linux/arm64'" >&2
  exit 1
fi

# Each platform is run by the digest of its OWN manifest, never twice by the index digest (the runner's Docker holds
# one image per reference and refuses the second platform: "cannot overwrite digest").
while IFS= read -r platform; do
  pref=$(DOCKER="$docker" "$here/platform-digest.sh" "$ref" "$platform") || exit 1
  got=$("$docker" run --rm --platform "$platform" "$pref" --version < /dev/null) \
    || { echo "::error::the image $pref does not run on $platform" >&2; exit 1; }
  "$here/check-version.sh" "$version" "$got" "image $pref on $platform"
done <<< "$platforms"
