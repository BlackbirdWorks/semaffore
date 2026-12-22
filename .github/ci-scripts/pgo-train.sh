#!/usr/bin/env bash
# PGO for the release binary. The training workload is bench/compare/train.py (docker and the aws CLI).
#   pgo-train.sh profile  <out.profdata>                      instrumented native build, training, merge
#   pgo-train.sh optimize <target> <in.profdata> <out binary>  build with the profile; a build for this machine also has
#                                                              to answer the workload
#   pgo-train.sh ship     <arm64.profdata> <prebuilt dir>      the release: both linux targets with zig, then adopt
#   pgo-train.sh adopt    <optimised dir> <prebuilt dir>       replace each plain binary that has an optimised one and
#                                                              say loudly which triples ship without (never fails them)
# <target> may carry a glibc suffix (x86_64-unknown-linux-gnu.2.36) for PGO_CARGO=zigbuild, which the release uses; the
# default is `cargo build`. The output binary is written only when everything before it succeeded. llvm-profdata comes
# from the rustup component llvm-tools-preview.
# A profile is gathered with a plain `cargo build`: instrumented binaries linked by zig do not write profiles reliably.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)

# Loud in the log, in the annotations and in the job summary: a plain binary must never ship silently.
warn() {
  echo "::warning title=PGO::$1"
  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then echo "- WARNING: $1" >> "$GITHUB_STEP_SUMMARY"; fi
}
note() {
  echo "$1"
  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then echo "- $1" >> "$GITHUB_STEP_SUMMARY"; fi
}

adopt() {
  local opt="$1" prebuilt="$2" bin triple
  for bin in "$prebuilt"/*/semaffore; do
    triple=$(basename "$(dirname "$bin")")
    if [[ -s "$opt/$triple/semaffore" ]]; then
      install -m 0755 "$opt/$triple/semaffore" "$bin"
      note "$triple: ships the profile-optimised binary"
    else
      warn "$triple: no optimised binary, the PLAIN build ships"
    fi
  done
}

# $1 the arm64 profile (gathered on an arm64 machine; may be missing), $2 the directory of the plain binaries. A
# target that fails keeps its plain binary. Each step is a child process, so that its `set -e` stays in force.
ship() {
  local arm_data="$1" prebuilt="$2" x86=x86_64-unknown-linux-gnu arm=aarch64-unknown-linux-gnu
  out_dir=$(mktemp -d)
  trap 'rm -rf "${out_dir:?}"' EXIT
  if ! { "$0" profile "$out_dir/x86_64.profdata" &&
    PGO_CARGO=zigbuild "$0" optimize "$x86.2.36" "$out_dir/x86_64.profdata" "$out_dir/$x86/semaffore"; }; then
    warn "$x86: the profile-optimised build failed"
  fi
  if [[ ! -s "$arm_data" ]]; then
    warn "$arm: no profile from the arm64 runner"
  elif ! PGO_CARGO=zigbuild "$0" optimize "$arm.2.36" "$arm_data" "$out_dir/$arm/semaffore"; then
    warn "$arm: the profile-optimised build failed"
  fi
  adopt "$out_dir" "$prebuilt"
}

setup() {
  cd "$root"
  export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}"
  host=$(rustc -vV | sed -n 's/^host: //p')
  # the same remapping as .goreleaser.yaml: no build or registry path stays in the binary
  remap="--remap-path-prefix=$HOME=/home --remap-path-prefix=$root=. --remap-path-prefix=$CARGO_TARGET_DIR=/target"
  work=$(mktemp -d)
  trap 'rm -rf "${work:?}"' EXIT
}

# runs the workload against the relay binary $1
train() {
  mkdir "${work:?}/run"
  cargo build --release --locked -p loadgen
  PYTHONDONTWRITEBYTECODE=1 python3 bench/compare/train.py "$work/run" "$1" "$CARGO_TARGET_DIR/release/loadgen"
}

profile() {
  local out="$1"
  [[ "$out" == /* ]] || out="$PWD/$out"
  setup
  llvm_bin="$(rustc --print sysroot)/lib/rustlib/$host/bin"
  [[ -x "$llvm_bin/llvm-profdata" ]] || { echo "llvm-profdata missing: rustup component add llvm-tools-preview" >&2; exit 1; }
  RUSTFLAGS="$remap -Cprofile-generate=$work/raw" CARGO_TARGET_DIR="$CARGO_TARGET_DIR/pgo-generate" \
    cargo build --release --locked --target "$host" -p semaffore
  train "$CARGO_TARGET_DIR/pgo-generate/$host/release/semaffore"
  mkdir -p "$(dirname "$out")"
  "$llvm_bin/llvm-profdata" merge -o "$out" "$work/raw"
  note "profile gathered on $host"
}

optimize() {
  local target="$1" data="$2" out="$3" triple built
  [[ -s "$data" ]] || { echo "no profile at $data" >&2; exit 1; }
  data=$(cd "$(dirname "$data")" && pwd)/$(basename "$data")
  [[ "$out" == /* ]] || out="$PWD/$out"
  setup
  triple="${target%%.*}"
  RUSTFLAGS="$remap -Cprofile-use=$data" CARGO_TARGET_DIR="$CARGO_TARGET_DIR/pgo-use" \
    cargo "${PGO_CARGO:-build}" --release --locked --target "$target" -p semaffore
  built="$CARGO_TARGET_DIR/pgo-use/$triple/release/semaffore"
  # a cross build cannot run here: the verify job of the release runs it
  if [[ "$triple" == "$host" ]]; then train "$built"; fi
  mkdir -p "$(dirname "$out")"
  install -m 0755 "$built" "$out"
  note "$triple: PGO"
}

usage="usage: pgo-train.sh profile <out> | optimize <target> <profdata> <out> | ship <arm64 profdata> <prebuilt dir> |
  adopt <optimised dir> <prebuilt dir>"
case "${1:-}" in
  profile) profile "${2:?$usage}" ;;
  optimize) optimize "${2:?$usage}" "${3:?$usage}" "${4:?$usage}" ;;
  ship) ship "${2:?$usage}" "${3:?$usage}" ;;
  adopt) adopt "${2:?$usage}" "${3:?$usage}" ;;
  *) echo "$usage" >&2; exit 2 ;;
esac
