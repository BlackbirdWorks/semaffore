#!/usr/bin/env bash
# Tests of the repo-specific release scripts (import-binary.sh and pgo-train.sh) against scratch data.
# No registry, no network, nothing is published. Run from anywhere: bash .github/ci-scripts/test-release-scripts.sh
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
pass=0
failed=0

ok() { pass=$((pass + 1)); echo "ok   $1"; }
bad() { failed=$((failed + 1)); echo "FAIL $1"; }


# --- import-binary.sh: an artifact download gives 0644, the imported binary must be executable ---------------------
mkdir -p "$work/pre/x86_64-unknown-linux-gnu" "$work/imp"
printf 'bin' > "$work/pre/x86_64-unknown-linux-gnu/semaffore"
chmod 0644 "$work/pre/x86_64-unknown-linux-gnu/semaffore"
if (cd "$work/imp" && SEMAFFORE_PREBUILT="$work/pre" "$here/import-binary.sh" zigbuild --target=x86_64-unknown-linux-gnu.2.36 --release) \
  && [[ -x "$work/imp/target/x86_64-unknown-linux-gnu/release/semaffore" ]]; then
  ok "import-binary: a 0644 input becomes executable"
else
  bad "import-binary: a 0644 input is not executable"
fi

# pgo-train.sh adopt: an optimised binary replaces the plain one; a missing one leaves it and is said loudly.
mkdir -p "$work/pgo/pre/a" "$work/pgo/pre/b" "$work/pgo/opt/a"
echo plain > "$work/pgo/pre/a/semaffore"; echo plain > "$work/pgo/pre/b/semaffore"; echo fast > "$work/pgo/opt/a/semaffore"
if GITHUB_STEP_SUMMARY="$work/pgo/summary" "$here/pgo-train.sh" adopt "$work/pgo/opt" "$work/pgo/pre" > "$work/pgo/out" 2>&1 &&
  [[ "$(cat "$work/pgo/pre/a/semaffore")" == fast && "$(cat "$work/pgo/pre/b/semaffore")" == plain && -x "$work/pgo/pre/a/semaffore" ]] &&
  grep -q '::warning .*b: no optimised binary, the PLAIN build ships' "$work/pgo/out" &&
  grep -q 'WARNING: b: ' "$work/pgo/summary"; then
  ok "pgo adopt: optimised where there is one, plain and loud otherwise"
else
  bad "pgo adopt ($(tail -n 1 "$work/pgo/out"))"
fi

# pgo-train.sh adopt-checked: the cross-built arm64 binary replaces the plain one only when its check succeeded.
checked_case() { # name, check outcome, expected shipped arm64 binary (fast|plain)
  local dir="$work/checked" arm=aarch64-unknown-linux-gnu x86=x86_64-unknown-linux-gnu got
  rm -rf "$dir"
  mkdir -p "$dir/pre/$arm" "$dir/pre/$x86" "$dir/opt/$arm"
  echo plain > "$dir/pre/$arm/semaffore"; echo amd > "$dir/pre/$x86/semaffore"; echo fast > "$dir/opt/$arm/semaffore"
  GITHUB_STEP_SUMMARY="$dir/summary" "$here/pgo-train.sh" adopt-checked "$2" "$dir/opt" "$dir/pre" > "$dir/out" 2>&1 || true
  got=$(cat "$dir/pre/$arm/semaffore")
  local loud=no
  if grep -q "::warning .*$arm: .*the PLAIN build ships" "$dir/out" && grep -q "WARNING: $arm: " "$dir/summary"; then loud=yes; fi
  if ! grep -q '::warning' "$dir/out"; then loud=none; fi
  local want=yes
  [[ "$3" != fast ]] || want=none
  # amd64 is not this step's business: untouched and no warning about it
  if [[ "$got" == "$3" && "$loud" == "$want" && "$(cat "$dir/pre/$x86/semaffore")" == amd ]] && ! grep -q "$x86" "$dir/out"; then
    ok "pgo checked: $1"
  else
    bad "pgo checked: $1 (shipped '$got': $(tail -n 1 "$dir/out"))"
  fi
}
checked_case "check passed, the optimised binary ships" success fast
checked_case "check failed, the plain binary ships, loud" failure plain
checked_case "check skipped, the plain binary ships, loud" skipped plain
checked_case "check job never ran, the plain binary ships, loud" "" plain

# pgo-train.sh optimize: the profile has to apply. A fake cargo builds a file and warns about $FAKE_MISSING workspace
# functions without a record, in the words of the compiler; aarch64 is not this host, so nothing is run.
mkdir -p "$work/gate/bin" "$work/gate/pre/aarch64-unknown-linux-gnu"
cat > "$work/gate/bin/rustc" <<'FAKE'
#!/usr/bin/env bash
echo 'host: x86_64-unknown-linux-gnu'
FAKE
cat > "$work/gate/bin/cargo" <<'FAKE'
#!/usr/bin/env bash
mkdir -p "$CARGO_TARGET_DIR/aarch64-unknown-linux-gnu/release"
echo fast > "$CARGO_TARGET_DIR/aarch64-unknown-linux-gnu/release/semaffore"
for ((i = 0; i < FAKE_MISSING; i++)); do
  echo "warning: semaffore.1-cgu.0: no profile data available for function _RNvC9semaffore4f$i Hash = 1 up to 0 count discarded" >&2
done
FAKE
chmod +x "$work/gate/bin/rustc" "$work/gate/bin/cargo"
echo data > "$work/gate/p.profdata"
gate_case() { # name, missing functions, what ships
  local opt="$work/gate/opt-$2" pre="$work/gate/pre"
  echo plain > "$pre/aarch64-unknown-linux-gnu/semaffore"
  PATH="$work/gate/bin:$PATH" FAKE_MISSING=$2 CARGO_TARGET_DIR="$work/gate/target" GITHUB_STEP_SUMMARY="$work/gate/summary" \
    "$here/pgo-train.sh" optimize aarch64-unknown-linux-gnu.2.36 "$work/gate/p.profdata" "$opt/aarch64-unknown-linux-gnu/semaffore" > "$work/gate/out" 2>&1 || true
  GITHUB_STEP_SUMMARY="$work/gate/summary" "$here/pgo-train.sh" adopt "$opt" "$pre" >> "$work/gate/out" 2>&1 || true
  local got
  got=$(cat "$pre/aarch64-unknown-linux-gnu/semaffore")
  if [[ "$got" == "$3" ]] && { [[ "$3" == fast ]] || grep -q '::warning .*the PLAIN build ships' "$work/gate/out"; }; then
    ok "pgo gate: $1"
  else
    bad "pgo gate: $1 (shipped '$got': $(tail -n 1 "$work/gate/out"))"
  fi
}
gate_case "a profile that matches ships optimised" 0 fast
gate_case "a profile that does not match ships plain, with a warning" 5000 plain

# pgo-train.sh ship: each platform's optimised binary is taken on its own, amd64 before arm64 starts. Fake cargo, rustc,
# python3 and llvm-profdata; the fake cargo fails the optimised build of $FAKE_FAIL, and at the arm64 one it notes what
# amd64 holds by then.
mkdir -p "$work/ship/bin" "$work/ship/sysroot/lib/rustlib/x86_64-unknown-linux-gnu/bin"
cat > "$work/ship/bin/rustc" <<'FAKE'
#!/usr/bin/env bash
if [[ "$1" == --print ]]; then echo "$FAKE_SYSROOT"; else echo 'host: x86_64-unknown-linux-gnu'; fi
FAKE
cat > "$work/ship/bin/cargo" <<'FAKE'
#!/usr/bin/env bash
triple=
while (($#)); do
  if [[ "$1" == --target ]]; then triple="${2%%.*}"; fi
  shift
done
[[ -n "$triple" ]] || exit 0
if [[ "${RUSTFLAGS:-}" == *profile-use* ]]; then
  if [[ "$triple" == aarch64-* ]]; then cp "$FAKE_PRE/x86_64-unknown-linux-gnu/semaffore" "$FAKE_PRE/../at-arm64"; fi
  if [[ "$triple" == "$FAKE_FAIL" ]]; then exit 1; fi
fi
mkdir -p "$CARGO_TARGET_DIR/$triple/release"
echo fast > "$CARGO_TARGET_DIR/$triple/release/semaffore"
FAKE
cat > "$work/ship/bin/python3" <<'FAKE'
#!/usr/bin/env bash
if [[ -n "${LLVM_PROFILE_FILE:-}" ]]; then
  mkdir -p "$(dirname "$LLVM_PROFILE_FILE")"
  echo raw > "$(dirname "$LLVM_PROFILE_FILE")/x.profraw"
fi
FAKE
cat > "$work/ship/sysroot/lib/rustlib/x86_64-unknown-linux-gnu/bin/llvm-profdata" <<'FAKE'
#!/usr/bin/env bash
echo data > "$3"
FAKE
chmod +x "$work/ship/bin/"* "$work/ship/sysroot/lib/rustlib/x86_64-unknown-linux-gnu/bin/llvm-profdata"
ship_case() { # name, failing triple, shipped amd64, arm64 waiting for its check (fast|none), amd64 when arm64 is built
  local dir="$work/ship/case" arm=aarch64-unknown-linux-gnu x86=x86_64-unknown-linux-gnu amd held=none seen loud=yes
  rm -rf "$dir"
  mkdir -p "$dir/pre/$x86" "$dir/pre/$arm" "$dir/arm-raw"
  echo plain > "$dir/pre/$x86/semaffore"; echo plain > "$dir/pre/$arm/semaffore"; echo raw > "$dir/arm-raw/a.profraw"
  PATH="$work/ship/bin:$PATH" FAKE_FAIL="$2" FAKE_PRE="$dir/pre" FAKE_SYSROOT="$work/ship/sysroot" \
    CARGO_TARGET_DIR="$dir/target" GITHUB_STEP_SUMMARY="$dir/summary" \
    "$here/pgo-train.sh" ship "$dir/arm-raw" "$dir/pre" "$dir/unchecked" > "$dir/out" 2>&1 || true
  amd=$(cat "$dir/pre/$x86/semaffore")
  if [[ -s "$dir/unchecked/$arm/semaffore" ]]; then held=$(cat "$dir/unchecked/$arm/semaffore"); fi
  seen=$(cat "$dir/at-arm64" 2> /dev/null || echo missing)
  if [[ -n "$2" ]] && ! grep -q "::warning .*$2: the profile-optimised build failed" "$dir/out"; then loud=no; fi
  if [[ "$amd $held $seen $loud" == "$3 $4 $5 yes" && "$(cat "$dir/pre/$arm/semaffore")" == plain ]]; then
    ok "pgo ship: $1"
  else
    bad "pgo ship: $1 (amd64 '$amd', arm64 '$held', at arm64 '$seen', warned $loud: $(tail -n 1 "$dir/out"))"
  fi
}
ship_case "both build: amd64 ships, arm64 waits for its check" "" fast fast fast
ship_case "arm64 fails: amd64 ships optimised, arm64 plain" aarch64-unknown-linux-gnu fast none fast
ship_case "amd64 fails: arm64 still waits for its check, amd64 plain" x86_64-unknown-linux-gnu plain fast plain

echo "$pass passed, $failed failed"
[[ "$failed" -eq 0 ]]
