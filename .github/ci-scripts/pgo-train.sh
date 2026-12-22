#!/usr/bin/env bash
# PGO for the release binary. The training workload is bench/compare/train.py (docker and the aws CLI).
#   pgo-train.sh profile    <out.profdata> [target]    instrument, train and merge, all on this machine
#   pgo-train.sh instrument <target> <out binary>      instrumented build; it writes where LLVM_PROFILE_FILE says
#   pgo-train.sh train      <binary> <raw dir>         the training workload against an instrumented binary
#   pgo-train.sh optimize   <target> <in.profdata> <out binary>
#                                                      build with the profile; fails when the profile does not apply;
#                                                      a build for this machine also has to answer the workload
#   pgo-train.sh ship       <arm64 raw dir> <prebuilt dir>
#                                                      the release: both linux targets with zig, then adopt
#   pgo-train.sh adopt      <optimised dir> <prebuilt dir>
#                                                      replace each plain binary that has an optimised one and say
#                                                      loudly which triples ship without (never fails them)
# <target> may carry a glibc suffix (x86_64-unknown-linux-gnu.2.36) for PGO_CARGO=zigbuild, which the release uses; the
# default is `cargo build`. An output is written only when everything before it succeeded. llvm-profdata comes from the
# rustup component llvm-tools-preview.
# The instrumented and the optimised build of a target must use the same builder (PGO_CARGO) on the same host
# architecture. Build scripts and procedural macros get other metadata hashes from `cargo zigbuild` than from
# `cargo build`, and on another host (Cargo hashes the `host:` line of `rustc -vV` for them); the crates that use them
# then get other symbol names, and the profile matches nothing, without a word from the compiler.
# Instrumented binaries linked by zig 0.15.2 do write their profile.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)

# More workspace functions than this without a record in the profile: it was made for another build.
MISSING_LIMIT=200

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

# $1 the arm64 raw profiles (written by an arm64 machine running the binary that `instrument` built on this one; may be
# missing), $2 the directory of the plain binaries. A target that fails keeps its plain binary. Each step is a child
# process, so that its `set -e` stays in force.
ship() {
  local arm_raw="$1" prebuilt="$2" x86=x86_64-unknown-linux-gnu arm=aarch64-unknown-linux-gnu
  out_dir=$(mktemp -d)
  trap 'rm -rf "${out_dir:?}"' EXIT
  if ! { PGO_CARGO=zigbuild "$0" profile "$out_dir/x86_64.profdata" "$x86.2.36" &&
    PGO_CARGO=zigbuild "$0" optimize "$x86.2.36" "$out_dir/x86_64.profdata" "$out_dir/$x86/semaffore"; }; then
    warn "$x86: the profile-optimised build failed"
  fi
  if ! compgen -G "$arm_raw/*.profraw" > /dev/null; then
    warn "$arm: no profile from the arm64 runner"
  elif ! { "$0" merge "$arm_raw" "$out_dir/aarch64.profdata" &&
    PGO_CARGO=zigbuild "$0" optimize "$arm.2.36" "$out_dir/aarch64.profdata" "$out_dir/$arm/semaffore"; }; then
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

absolute() {
  if [[ "$1" == /* ]]; then echo "$1"; else echo "$PWD/$1"; fi
}

# runs the workload against the relay binary $1 (needs setup)
workload() {
  mkdir "${work:?}/run"
  cargo build --release --locked -p loadgen
  PYTHONDONTWRITEBYTECODE=1 python3 bench/compare/train.py "$work/run" "$1" "$CARGO_TARGET_DIR/release/loadgen"
}

instrument() {
  local target="$1" out triple
  out=$(absolute "$2")
  setup
  triple="${target%%.*}"
  # train says where the profiles go (LLVM_PROFILE_FILE), so the directory compiled in is never used
  RUSTFLAGS="$remap -Cprofile-generate=/nonexistent" CARGO_TARGET_DIR="$CARGO_TARGET_DIR/pgo-generate" \
    cargo "${PGO_CARGO:-build}" --release --locked --target "$target" -p semaffore
  mkdir -p "$(dirname "$out")"
  install -m 0755 "$CARGO_TARGET_DIR/pgo-generate/$triple/release/semaffore" "$out"
  note "$triple: instrumented binary built on $host"
}

train() {
  local binary raw
  binary=$(absolute "$1")
  raw=$(absolute "$2")
  setup
  chmod +x "$binary" # an artifact download drops the bit
  LLVM_PROFILE_FILE="$raw/%m-%p.profraw" workload "$binary"
  compgen -G "$raw/*.profraw" > /dev/null || { echo "the instrumented binary wrote no profile" >&2; exit 1; }
  note "profile gathered on $host"
}

merge() {
  local raw out llvm_bin
  raw=$(absolute "$1")
  out=$(absolute "$2")
  setup
  llvm_bin="$(rustc --print sysroot)/lib/rustlib/$host/bin"
  [[ -x "$llvm_bin/llvm-profdata" ]] || { echo "llvm-profdata missing: rustup component add llvm-tools-preview" >&2; exit 1; }
  mkdir -p "$(dirname "$out")"
  "$llvm_bin/llvm-profdata" merge -o "$out" "$raw"/*.profraw
}

profile() {
  local out
  out=$(absolute "$1")
  setup
  "$0" instrument "${2:-$host}" "$work/semaffore"
  "$0" train "$work/semaffore" "$work/raw"
  "$0" merge "$work/raw" "$out"
}

optimize() {
  local target="$1" data="$2" out="$3" triple built
  [[ -s "$data" ]] || { echo "no profile at $data" >&2; exit 1; }
  data=$(absolute "$data")
  out=$(absolute "$out")
  setup
  triple="${target%%.*}"
  # A profile whose names do not match is otherwise ignored without a word. Cargo caps the lints of registry crates, so
  # only the crates of this workspace warn.
  RUSTFLAGS="$remap -Cprofile-use=$data -Cllvm-args=-pgo-warn-missing-function" CARGO_TARGET_DIR="$CARGO_TARGET_DIR/pgo-use" \
    cargo "${PGO_CARGO:-build}" --release --locked --target "$target" -p semaffore > "$work/build.log" 2>&1 ||
    { tail -n 100 "$work/build.log" >&2; exit 1; }
  missing=$(grep -c 'no profile data available for function .*semaffore' "$work/build.log") || true
  note "$triple: $missing workspace functions without a profile (limit $MISSING_LIMIT)"
  if ((missing > MISSING_LIMIT)); then
    echo "the profile does not apply to this build" >&2
    exit 1
  fi
  built="$CARGO_TARGET_DIR/pgo-use/$triple/release/semaffore"
  # a cross build cannot run here: the verify job of the release runs it
  if [[ "$triple" == "$host" ]]; then workload "$built"; fi
  mkdir -p "$(dirname "$out")"
  install -m 0755 "$built" "$out"
  note "$triple: PGO"
}

usage="usage: pgo-train.sh profile <out> [target] | instrument <target> <out> | train <binary> <raw dir> |
  merge <raw dir> <out> | optimize <target> <profdata> <out> | ship <arm64 raw dir> <prebuilt dir> |
  adopt <optimised dir> <prebuilt dir>"
case "${1:-}" in
  profile) profile "${2:?$usage}" "${3:-}" ;;
  instrument) instrument "${2:?$usage}" "${3:?$usage}" ;;
  train) train "${2:?$usage}" "${3:?$usage}" ;;
  merge) merge "${2:?$usage}" "${3:?$usage}" ;;
  optimize) optimize "${2:?$usage}" "${3:?$usage}" "${4:?$usage}" ;;
  ship) ship "${2:?$usage}" "${3:?$usage}" ;;
  adopt) adopt "${2:?$usage}" "${3:?$usage}" ;;
  *) echo "$usage" >&2; exit 2 ;;
esac
