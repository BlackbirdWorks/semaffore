#!/usr/bin/env bash
# PGO for the release binary. The training workload is bench/compare/train.py (docker and the aws CLI).
#   pgo-train.sh profile    <out.profdata> [target]    instrument, train and merge, all on this machine
#   pgo-train.sh instrument <target> <out binary>      instrumented build; it writes where LLVM_PROFILE_FILE says
#   pgo-train.sh train      <binary> <raw dir>         the training workload against an instrumented binary
#   pgo-train.sh optimize   <target> <in.profdata> <out binary>
#                                                      build with the profile; fails when the profile does not apply;
#                                                      a build for this machine also has to answer the workload
#   pgo-train.sh ship       <arm64 raw dir> <prebuilt dir> <unchecked dir> <aside dir>
#                                                      the release: both linux targets with zig; the amd64 one (built
#                                                      and run on an amd64 machine) replaces its plain binary, the
#                                                      cross-built arm64 one has not run and goes to <unchecked dir>.
#                                                      The replaced amd64 plain binary is kept in <aside dir>
#   pgo-train.sh check      <binary>                   the training workload against an optimised binary; no profile
#   pgo-train.sh measure    <plain> <optimised>        the numbers of both for the job summary. A report only: the
#                                                      workflow runs it in its own step, after everything that ships
#   pgo-train.sh adopt      <optimised dir> <prebuilt dir> [triple]
#                                                      replace each plain binary (or that of one triple) that has an
#                                                      optimised one and say loudly which ship without (never fails them)
#   pgo-train.sh adopt-checked <check outcome> <unchecked dir> <prebuilt dir>
#                                                      arm64: adopt only when `check` succeeded on an arm64 machine
# <target> may carry a glibc suffix (x86_64-unknown-linux-gnu.2.36) for PGO_CARGO=zigbuild, which the release uses; the
# default is `cargo build`. With PGO_CARGO set the build goes through `cargo auditable`, as every release build does. An output is written only when everything before it succeeded. llvm-profdata comes from the
# rustup component llvm-tools-preview.
# The instrumented and the optimised build of a target must use the same builder (PGO_CARGO) on the same host
# architecture. Build scripts and procedural macros get other metadata hashes from `cargo zigbuild` than from
# `cargo build`, and on another host (Cargo hashes the `host:` line of `rustc -vV` for them); the crates that use them
# then get other symbol names, and the profile matches nothing, without a word from the compiler.
# Instrumented binaries linked by zig 0.15.2 do write their profile.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
# $0 may be relative, and `setup` changes the directory
self="$root/.github/ci-scripts/pgo-train.sh"
arm=aarch64-unknown-linux-gnu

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

# The first error line of the log $1, else its last line: what a caught failure says in its warning.
why() {
  local line
  line=$(grep -m 1 -E '^(error|::error::)' "$1") || line=$(grep -v '^[[:space:]]*$' "$1" | tail -n 1) || line="no output"
  echo "${line#::error::}"
}

adopt() {
  local opt="$1" prebuilt="$2" only="${3:-*}" bin triple
  for bin in "$prebuilt"/$only/semaffore; do
    triple=$(basename "$(dirname "$bin")")
    if [[ -s "$opt/$triple/semaffore" ]]; then
      install -m 0755 "$opt/$triple/semaffore" "$bin"
      note "$triple: ships the profile-optimised binary"
    else
      warn "$triple: no optimised binary, the PLAIN build ships"
    fi
  done
}

# The cross-built arm64 binary may only replace the plain one after it answered the workload on arm64. $1 is the outcome
# of that check; empty when it never ran.
adopt_checked() {
  local outcome="$1" opt="$2" prebuilt="$3"
  if [[ "$outcome" == success && -s "$opt/$arm/semaffore" ]]; then
    adopt "$opt" "$prebuilt" "$arm"
  else
    warn "$arm: no optimised binary that passed the check on arm64 (check: ${outcome:-not run}), the PLAIN build ships"
  fi
}

# $1 the arm64 raw profiles (written by an arm64 machine running the binary that `instrument` built on this one; may be
# missing), $2 the directory of the plain binaries, $3 where the arm64 binary waits for its check, $4 where the replaced
# amd64 plain binary is kept for `measure`. A target that fails keeps its plain binary. Each step is a child process, so
# that its `set -e` stays in force.
ship() {
  local arm_raw="$1" prebuilt="$2" unchecked="$3" aside="$4" x86=x86_64-unknown-linux-gnu log
  out_dir=$(mktemp -d)
  trap 'rm -rf "${out_dir:?}"' EXIT
  log="$out_dir/build.log"
  if ! { PGO_CARGO=zigbuild "$self" profile "$out_dir/x86_64.profdata" "$x86.2.36" &&
    PGO_CARGO=zigbuild "$self" optimize "$x86.2.36" "$out_dir/x86_64.profdata" "$out_dir/$x86/semaffore"; } 2>&1 | tee "$log"; then
    warn "$x86: the profile-optimised build failed: $(why "$log")"
  fi
  if [[ -s "$out_dir/$x86/semaffore" ]]; then
    # for the numbers only: failing to keep it must not stop the adoption
    install -D -m 0755 "$prebuilt/$x86/semaffore" "$aside/$x86/semaffore-plain" || note "$x86: the plain binary was not kept"
  fi
  # before arm64 starts: its failure or the step's time limit must not lose a finished amd64 binary
  adopt "$out_dir" "$prebuilt" "$x86"
  if ! compgen -G "$arm_raw/*.profraw" > /dev/null; then
    warn "$arm: no profile from the arm64 runner"
  elif ! { "$self" merge "$arm_raw" "$out_dir/aarch64.profdata" &&
    PGO_CARGO=zigbuild "$self" optimize "$arm.2.36" "$out_dir/aarch64.profdata" "$out_dir/$arm/semaffore"; } 2>&1 | tee "$log"; then
    warn "$arm: the profile-optimised build failed: $(why "$log")"
  fi
  if [[ -s "$out_dir/$arm/semaffore" ]]; then
    install -D -m 0755 "$out_dir/$arm/semaffore" "$unchecked/$arm/semaffore"
    # for the numbers of `measure`; it never ships from here
    install -m 0755 "$prebuilt/$arm/semaffore" "$unchecked/$arm/semaffore-plain"
  fi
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

# One pair for the job summary: the same workload against the plain and the optimised binary, on this machine. It
# reports and never gates.
measure() {
  local plain="$1" optimised="$2" machine label bin rows row
  machine=$(uname -m)
  if [[ ! -s "$plain" || ! -s "$optimised" ]]; then
    note "$machine: plain against PGO not measured, there is no pair of binaries"
    return 0
  fi
  for label in plain PGO; do
    bin="$plain"
    [[ "$label" == plain ]] || bin="$optimised"
    if rows=$(GITHUB_STEP_SUMMARY='' "$self" check "$bin" 2>&1); then
      while IFS= read -r row; do note "$machine $label: $row"; done < <(grep 'req/s' <<< "$rows")
    else
      tail -n 60 <<< "$rows" >&2
      note "$machine $label: not measured, the workload failed (the step log has its last lines)"
    fi
  done
}

check() {
  local binary
  binary=$(absolute "$1")
  setup
  chmod +x "$binary" # an artifact download drops the bit
  workload "$binary"
  note "$host: the optimised binary answered the training workload"
}

instrument() {
  local target="$1" out triple
  out=$(absolute "$2")
  setup
  triple="${target%%.*}"
  # train says where the profiles go (LLVM_PROFILE_FILE), so the directory compiled in is never used
  RUSTFLAGS="$remap -Cprofile-generate=/nonexistent" CARGO_TARGET_DIR="$CARGO_TARGET_DIR/pgo-generate" \
    cargo ${PGO_CARGO:+auditable} "${PGO_CARGO:-build}" --release --locked --target "$target" -p semaffore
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
  "$self" instrument "${2:-$host}" "$work/semaffore"
  "$self" train "$work/semaffore" "$work/raw"
  "$self" merge "$work/raw" "$out"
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
    cargo ${PGO_CARGO:+auditable} "${PGO_CARGO:-build}" --release --locked --target "$target" -p semaffore > "$work/build.log" 2>&1 ||
    { { grep -m 1 '^error' "$work/build.log" || true; tail -n 100 "$work/build.log"; } >&2; exit 1; }
  missing=$(grep -c 'no profile data available for function .*semaffore' "$work/build.log") || true
  note "$triple: $missing workspace functions without a profile (limit $MISSING_LIMIT)"
  if ((missing > MISSING_LIMIT)); then
    echo "the profile does not apply to this build" >&2
    exit 1
  fi
  built="$CARGO_TARGET_DIR/pgo-use/$triple/release/semaffore"
  # a cross build cannot run here: whoever ships it has to `check` it on a machine of its architecture
  if [[ "$triple" == "$host" ]]; then workload "$built"; fi
  mkdir -p "$(dirname "$out")"
  install -m 0755 "$built" "$out"
  if [[ "$triple" == "$host" ]]; then note "$triple: PGO"; else note "$triple: built with the profile, not run yet"; fi
}

usage="usage: pgo-train.sh profile <out> [target] | instrument <target> <out> | train <binary> <raw dir> |
  merge <raw dir> <out> | optimize <target> <profdata> <out> | ship <arm64 raw dir> <prebuilt dir> <unchecked dir> <aside dir> |
  check <binary> | measure <plain> <optimised> | adopt <optimised dir> <prebuilt dir> [triple] |
  adopt-checked <check outcome> <unchecked dir> <prebuilt dir>"
case "${1:-}" in
  profile) profile "${2:?$usage}" "${3:-}" ;;
  instrument) instrument "${2:?$usage}" "${3:?$usage}" ;;
  train) train "${2:?$usage}" "${3:?$usage}" ;;
  merge) merge "${2:?$usage}" "${3:?$usage}" ;;
  optimize) optimize "${2:?$usage}" "${3:?$usage}" "${4:?$usage}" ;;
  ship) ship "${2:?$usage}" "${3:?$usage}" "${4:?$usage}" "${5:?$usage}" ;;
  check) check "${2:?$usage}" ;;
  measure) measure "${2:?$usage}" "${3:?$usage}" ;;
  adopt) adopt "${2:?$usage}" "${3:?$usage}" "${4:-}" ;;
  # the outcome is empty when the check job did not run
  adopt-checked) adopt_checked "${2-}" "${3:?$usage}" "${4:?$usage}" ;;
  *) echo "$usage" >&2; exit 2 ;;
esac
