#!/usr/bin/env bash
# Prints the digest of the manifest of ONE platform of a published image index. The runner's Docker (classic image
# store) keeps one image per reference, so a second platform pulled under the same index digest is refused
# ("cannot overwrite digest"): each platform has to be run by its own manifest digest. The attestation manifests
# (unknown/unknown) are never a match; exactly one manifest must match.
# Usage: platform-digest.sh <image@sha256:index digest> <os/architecture>   prints <image@sha256:platform digest>
# DOCKER overrides the docker command (the tests use a fake one).
set -euo pipefail

docker="${DOCKER:-docker}"
ref="${1:?usage: platform-digest.sh <image@digest> <os/arch>}"
platform="${2:?usage: platform-digest.sh <image@digest> <os/arch>}"
[[ "$ref" == *@sha256:* ]] || { echo "::error::$ref is not a reference by digest" >&2; exit 1; }

raw=$("$docker" buildx imagetools inspect "$ref" --raw < /dev/null) || { echo "::error::cannot read the index of $ref" >&2; exit 1; }
digests=$(jq -r --arg os "${platform%%/*}" --arg arch "${platform#*/}" \
  '.manifests[]? | select(.platform.os == $os and .platform.architecture == $arch) | .digest' <<< "$raw") \
  || { echo "::error::the index of $ref is not readable" >&2; exit 1; }
if [[ -z "$digests" || "$(wc -l <<< "$digests")" -ne 1 || ! "$digests" =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo "::error::the index of $ref has no single manifest for $platform (found: ${digests:-none})" >&2
  exit 1
fi
echo "${ref%@*}@$digests"
