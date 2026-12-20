#!/usr/bin/env bash
# Stands in for `cargo zigbuild` in the publish job (SEMAFFORE_PREBUILT=<dir>, see .goreleaser.yaml): GoReleaser calls it
# as `import-binary.sh zigbuild --target=<triple>[.<glibc>] ...` and then picks the binary up from
# target/<triple>/release/semaffore. The binary is the one the build job compiled; nothing is compiled here.
set -euo pipefail
dir="${SEMAFFORE_PREBUILT:?SEMAFFORE_PREBUILT is not set}"
triple=""
for arg in "$@"; do
  case "$arg" in --target=*) triple="${arg#--target=}"; triple="${triple%.*.*}" ;; esac
done
[[ -n "$triple" ]] || { echo "no --target in the arguments: $*" >&2; exit 1; }
[[ -f "$dir/$triple/semaffore" ]] || { echo "no prebuilt binary for $triple in $dir" >&2; exit 1; }
mkdir -p "target/$triple/release"
# Explicit mode: an artifact download hands the file back as 0644, and the image entrypoint needs the execute bit.
install -m 0755 "$dir/$triple/semaffore" "target/$triple/release/semaffore"
