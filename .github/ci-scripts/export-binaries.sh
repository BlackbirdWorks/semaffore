#!/usr/bin/env bash
# Build side of the build/publish split: copies the binaries GoReleaser built (dist/semaffore_<triple>[.<glibc>]/semaffore)
# to $1/<triple>/semaffore, the layout import-binary.sh reads in the publish job. Fails when a target is missing.
set -euo pipefail
out="${1:?usage: export-binaries.sh <output dir>}"
for triple in x86_64-unknown-linux-gnu aarch64-unknown-linux-gnu; do
  src=$(compgen -G "dist/semaffore_${triple}*/semaffore" | head -1 || true)
  [[ -n "$src" ]] || { echo "::error::no binary built for $triple"; exit 1; }
  mkdir -p "$out/$triple"
  cp -p "$src" "$out/$triple/semaffore"
done
