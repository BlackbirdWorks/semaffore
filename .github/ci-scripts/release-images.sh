#!/usr/bin/env bash
# List the container images a GoReleaser release pushed: one JSON entry per distinct image
# repository and digest, read from the artifacts.json GoReleaser writes in its dist directory.
# Usage: release-images.sh <path to artifacts.json>
# Prints a compact JSON array such as [{"digest":"sha256:<hex>","name":"ghcr.io/<owner>/<image>"}].
# `dockers_v2` makes one artifact per image tag, all of one build with the same digest, so the
# tag is dropped and the entries are de-duplicated: each digest is signed and attested once.
# Exits non-zero when the file has no image or an image has no valid sha256 digest, so a release
# that published nothing signable is never treated as complete.
set -euo pipefail

if [[ $# -ne 1 ]]; then
	echo "usage: release-images.sh <artifacts.json>" >&2
	exit 2
fi

# \A and \z anchor the whole string: `^` and `$` would also accept a trailing newline.
jq -c '
  [ .[] | select(.type == "Docker Image")
        | { name: (.name | sub(":[^:/]+$"; "")), digest: (.extra.Digest // "") } ]
  | unique
  | if length == 0 then error("no container image in the artifacts")
    elif all(.[]; .digest | test("\\Asha256:[0-9a-f]{64}\\z")) then .
    else error("an image has no sha256 digest") end
' "$1"
