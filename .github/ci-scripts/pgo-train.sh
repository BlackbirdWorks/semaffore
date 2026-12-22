#!/usr/bin/env bash
# PGO and BOLT for the release binary. The training workload is bench/compare/train.py (docker and the aws CLI).
#   pgo-train.sh profile  <out.profdata>                      instrumented native build, training, merge
#   pgo-train.sh optimize <target> <in.profdata> <out binary>  build with the profile; then BOLT when llvm-bolt is found
#                                                              and the target is this machine
#   pgo-train.sh ship     <arm64.profdata> <prebuilt dir>      the release: both linux targets with zig, then adopt
#   pgo-train.sh adopt    <optimised dir> <prebuilt dir>       replace each plain binary that has an optimised one and
#                                                              say loudly which triples ship without (never fails them)
# <target> may carry a glibc suffix (x86_64-unknown-linux-gnu.2.36) for PGO_CARGO=zigbuild, which the release uses; the
# default is `cargo build`. The output binary is written only when everything before it succeeded. llvm-profdata comes
# from the rustup component llvm-tools-preview. LLVM_BOLT and MERGE_FDATA name the BOLT tools.
# A profile is gathered with a plain `cargo build`: instrumented binaries linked by zig do not write profiles reliably.
# BOLT needs the relocations kept by the linker, which `zig cc` refuses (--emit-relocs). So a BOLT build for a pinned
# glibc is linked by gcc in the Debian 12 image of the toolchain, whose glibc is 2.36, that of the runtime image.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
# rust:1.100.1-bookworm; the version follows rust-toolchain.toml
BOOKWORM_IMAGE="docker.io/library/rust@sha256:ee8a3230f0354f37138a93947f3e75893448215e160623e125340aa2da114b1d"

# Loud in the log, in the annotations and in the job summary: a plain binary must never ship silently.
warn() {
  echo "::warning title=PGO/BOLT::$1"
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
  llvm_bin="$(rustc --print sysroot)/lib/rustlib/$host/bin"
  # the same remapping as .goreleaser.yaml: no build or registry path stays in the binary
  remap="--remap-path-prefix=$HOME=/home --remap-path-prefix=$root=. --remap-path-prefix=$CARGO_TARGET_DIR=/target"
  work=$(mktemp -d)
  trap 'rm -rf "${work:?}"' EXIT
}

# runs the workload against the relay binary $1, each time in a fresh directory
train() {
  local run
  run=$(mktemp -d "${work:?}/run.XXXXXX")
  cargo build --release --locked -p loadgen
  PYTHONDONTWRITEBYTECODE=1 python3 bench/compare/train.py "$run" "$1" "$CARGO_TARGET_DIR/release/loadgen"
}

profile() {
  local out="$1"
  [[ "$out" == /* ]] || out="$PWD/$out"
  setup
  [[ -x "$llvm_bin/llvm-profdata" ]] || { echo "llvm-profdata missing: rustup component add llvm-tools-preview" >&2; exit 1; }
  RUSTFLAGS="$remap -Cprofile-generate=$work/raw" CARGO_TARGET_DIR="$CARGO_TARGET_DIR/pgo-generate" \
    cargo build --release --locked --target "$host" -p semaffore
  train "$CARGO_TARGET_DIR/pgo-generate/$host/release/semaffore"
  mkdir -p "$(dirname "$out")"
  "$llvm_bin/llvm-profdata" merge -o "$out" "$work/raw"
  note "profile gathered on $host"
}

# the relay for target $1 with profile $2, unstripped and with relocations, linked in the Debian 12 image
build_in_bookworm() {
  local triple="$1" data="$2"
  mkdir -p "$CARGO_TARGET_DIR/pgo-use"
  docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -e SEMAFFORE_VERSION -e CARGO_BUILD_JOBS \
    -e CARGO_PROFILE_RELEASE_STRIP=false \
    -e RUSTFLAGS="--remap-path-prefix=/usr/local=/home --remap-path-prefix=/src=. --remap-path-prefix=/target=/target \
-Cprofile-use=/pgo/merged.profdata -Clink-arg=-Wl,--emit-relocs" \
    -v "$root:/src:ro" -v "$CARGO_TARGET_DIR/pgo-use:/target" -v "$data:/pgo/merged.profdata:ro" -w /src \
    "$BOOKWORM_IMAGE" cargo build --release --locked --target "$triple" --target-dir /target -p semaffore
}

# $1 the PGO binary with symbols and relocations, $2 the output
bolt() {
  local in="$1" out="$2"
  "$LLVM_BOLT" "$in" -instrument --instrumentation-file="$work/fdata" --instrumentation-file-append-pid \
    -o "$work/instrumented" || return 1
  train "$work/instrumented" || return 1
  "$MERGE_FDATA" "$work"/fdata* > "$work/merged.fdata" || return 1
  "$LLVM_BOLT" "$in" -o "$work/bolted" -data="$work/merged.fdata" -reorder-blocks=ext-tsp \
    -reorder-functions=cdsort -split-functions -split-all-cold -icf=1 -use-gnu-stack -dyno-stats || return 1
  "$llvm_bin/rust-objcopy" --strip-all "$work/bolted" "$out" || return 1
  # BOLT rewrites the binary: the whole workload once more shows that the result answers as it should
  train "$out" || return 1
}

optimize() {
  local target="$1" data="$2" out="$3" triple built flags with_bolt=false
  [[ -s "$data" ]] || { echo "no profile at $data" >&2; exit 1; }
  data=$(cd "$(dirname "$data")" && pwd)/$(basename "$data")
  [[ "$out" == /* ]] || out="$PWD/$out"
  setup
  triple="${target%%.*}"
  export LLVM_BOLT="${LLVM_BOLT:-llvm-bolt}" MERGE_FDATA="${MERGE_FDATA:-merge-fdata}"
  flags="$remap -Cprofile-use=$data"
  if [[ "$triple" == "$host" ]]; then
    if command -v "$LLVM_BOLT" > /dev/null && command -v "$MERGE_FDATA" > /dev/null; then
      with_bolt=true
    else
      warn "$triple: llvm-bolt not found, PGO only"
    fi
  fi
  # BOLT rewrites the linked binary: it needs the relocations and the symbols
  if $with_bolt && [[ "${PGO_CARGO:-build}" == zigbuild ]]; then
    if ! build_in_bookworm "$triple" "$data"; then
      warn "$triple: the build for BOLT failed, PGO only"
      with_bolt=false
    fi
  elif $with_bolt; then
    flags+=" -Clink-arg=-Wl,--emit-relocs"
    CARGO_PROFILE_RELEASE_STRIP=false RUSTFLAGS="$flags" CARGO_TARGET_DIR="$CARGO_TARGET_DIR/pgo-use" \
      cargo build --release --locked --target "$triple" -p semaffore
  fi
  if ! $with_bolt; then
    RUSTFLAGS="$flags" CARGO_TARGET_DIR="$CARGO_TARGET_DIR/pgo-use" \
      cargo "${PGO_CARGO:-build}" --release --locked --target "$target" -p semaffore
  fi
  built="$CARGO_TARGET_DIR/pgo-use/$triple/release/semaffore"
  if $with_bolt && bolt "$built" "$work/final"; then
    note "$triple: PGO and BOLT"
  else
    if $with_bolt; then
      warn "$triple: BOLT failed, PGO only"
      "$llvm_bin/rust-objcopy" --strip-all "$built" "$work/final"
    else
      cp "$built" "$work/final"
    fi
    # a cross build cannot run here: the verify job of the release runs it
    if [[ "$triple" == "$host" ]]; then train "$work/final"; fi
    note "$triple: PGO"
  fi
  mkdir -p "$(dirname "$out")"
  install -m 0755 "$work/final" "$out"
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
