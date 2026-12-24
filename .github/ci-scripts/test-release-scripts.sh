#!/usr/bin/env bash
# Tests of the repo-specific release scripts (import-binary.sh, check-sbom.sh,
# install-release-tools.sh and the pgo-*.sh scripts) and of coverage-report.py against scratch data.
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

# install-release-tools.sh build: the cross targets must end up installed. The fake rustup does what rustup does:
# `toolchain install` without a toolchain name installs what rust-toolchain.toml says and ignores --target.
mkdir -p "$work/tools/bin"
for tool in cargo curl sha256sum tar sudo; do printf '#!/usr/bin/env bash\nexit 0\n' > "$work/tools/bin/$tool"; done
cat > "$work/tools/bin/rustup" <<'FAKE'
#!/usr/bin/env bash
if [[ "$1 $2" == "target add" ]]; then shift 2; printf '%s\n' "$@" >> "$FAKE_TARGETS"; fi
FAKE
chmod +x "$work/tools/bin/"*
: > "$work/tools/targets"
PATH="$work/tools/bin:$PATH" FAKE_TARGETS="$work/tools/targets" "$here/install-release-tools.sh" build > "$work/tools/out" 2>&1 || true
got=$(sort "$work/tools/targets" | tr '\n' ' ')
if [[ "$got" == "aarch64-unknown-linux-gnu x86_64-unknown-linux-gnu " ]]; then
  ok "install tools: both linux targets are added"
else
  bad "install tools: both linux targets are added (got '$got')"
fi

# pgo-step.sh: an allowed failure keeps its exit status and says why in its output; so do warnings of a step that passed.
step_case() { # name, want status, want cause, shell command
  local status=0 got
  : > "$work/step.output"
  GITHUB_OUTPUT="$work/step.output" "$here/pgo-step.sh" bash -c "$4" > "$work/step.log" 2>&1 || status=$?
  got=$(sed -n 's/^cause=//p' "$work/step.output")
  if [[ "$status" == "$2" && "$got" == "$3" ]]; then ok "pgo step: $1"; else bad "pgo step: $1 (status $status, cause '$got')"; fi
}
step_case "passed, nothing to say" 0 "" "echo fine"
step_case "failed: the first error line" 101 "exit 101: error[E0463]: can't find crate" \
  "echo 'Compiling x'; echo \"error[E0463]: can't find crate\" >&2; echo 'error: could not compile'; exit 101"
step_case "failed without an error line: the last line" 1 "exit 1: the relay did not get ready" \
  "echo starting; echo 'the relay did not get ready'; echo; exit 1"
step_case "passed with PGO warnings" 0 "a: no profile; b: no binary" \
  "echo '::warning title=PGO::a: no profile'; echo '::warning title=PGO::b: no binary'"

# pgo-report.sh: names every step that failed or left a cause, for the job and for the job `outcome`.
: > "$work/report.output"
GITHUB_OUTPUT="$work/report.output" GITHUB_STEP_SUMMARY="$work/report.summary" "$here/pgo-report.sh" \
  "build it" failure "exit 101: error: x" "upload it" skipped "" "download it" failure "" "ship it" success "no profile" \
  > "$work/report.log" 2>&1 || true
want="build it: exit 101: error: x | download it: failure, see the step log | ship it: no profile"
if [[ "$(sed -n 's/^failed=//p' "$work/report.output")" == "$want" ]] &&
  grep -q '::warning title=PGO::build it: exit 101' "$work/report.log" && grep -q 'WARNING: ship it: ' "$work/report.summary"; then
  ok "pgo report: failed steps and causes, not the skipped ones"
else
  bad "pgo report ($(cat "$work/report.output"))"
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
    "$here/pgo-train.sh" ship "$dir/arm-raw" "$dir/pre" "$dir/unchecked" "$dir/aside" > "$dir/out" 2>&1 || true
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
# The plain-versus-PGO pair is a report of its own: `ship` only keeps the plain amd64 binary aside (arm64: next to the
# binary that waits for its check), `check` runs the workload once, `measure` writes the pair and never fails.
cat > "$work/ship/bin/python3" <<'FAKE'
#!/usr/bin/env bash
if [[ -n "${LLVM_PROFILE_FILE:-}" ]]; then
  mkdir -p "$(dirname "$LLVM_PROFILE_FILE")"
  echo raw > "$(dirname "$LLVM_PROFILE_FILE")/x.profraw"
fi
# the third argument is the relay binary; its content says which build it is
if [[ -n "${FAKE_CALLS:-}" ]]; then cat "$3" >> "$FAKE_CALLS"; fi
if [[ "$(cat "$3")" == broken ]]; then echo "the relay did not get ready" >&2; exit 1; fi
echo "single plain: 20000 x 200, $(cat "$3") req/s"
FAKE
x86=x86_64-unknown-linux-gnu arm=aarch64-unknown-linux-gnu
ship_case "with a workload that says its numbers" "" fast fast fast
if ! grep -q 'plain: single plain' "$work/ship/case/summary" && [[ "$(cat "$work/ship/case/aside/$x86/semaffore-plain")" == plain &&
  "$(cat "$work/ship/case/unchecked/$arm/semaffore-plain")" == plain ]]; then
  ok "pgo ship: measures nothing, keeps both plain binaries for the measure steps"
else
  bad "pgo ship: measures nothing, keeps both plain binaries ($(cat "$work/ship/case/summary"))"
fi
: > "$work/ship/calls"
PATH="$work/ship/bin:$PATH" FAKE_CALLS="$work/ship/calls" GITHUB_STEP_SUMMARY="$work/ship/summary" "$here/pgo-train.sh" check \
  "$work/ship/case/unchecked/$arm/semaffore" "$work/ship/case/unchecked/$arm/semaffore-plain" > "$work/ship/out" 2>&1 || true
if [[ "$(cat "$work/ship/calls")" == fast ]]; then
  ok "pgo check: runs the workload once, no measuring under its time limit"
else
  bad "pgo check: runs the workload once (ran: $(tr '\n' ' ' < "$work/ship/calls"))"
fi
measure_case() { # name, plain content, expected summary pattern, expected output pattern
  local dir="$work/measure" status=0
  rm -rf "$dir"
  mkdir -p "$dir"
  [[ -z "$2" ]] || echo "$2" > "$dir/plain"
  echo fast > "$dir/pgo"
  PATH="$work/ship/bin:$PATH" GITHUB_STEP_SUMMARY="$dir/summary" "$here/pgo-train.sh" measure "$dir/plain" "$dir/pgo" \
    > "$dir/out" 2>&1 || status=$?
  if [[ "$status" == 0 ]] && grep -q "$3" "$dir/summary" && grep -q "$4" "$dir/out" && ! grep -q '::warning' "$dir/out"; then
    ok "pgo measure: $1"
  else
    bad "pgo measure: $1 (status $status: $(cat "$dir/summary" 2> /dev/null))"
  fi
}
measure_case "writes the plain numbers" plain 'plain: single plain: .* plain req/s' 'PGO: single plain'
measure_case "writes the PGO numbers" plain 'PGO: single plain: .* fast req/s' 'plain: single plain'
measure_case "a failed workload shows its output and fails nothing" broken 'plain: not measured' '^the relay did not get ready'
measure_case "no plain binary, nothing to compare" "" 'not measured, there is no pair' 'not measured'

# A failure that `ship` catches still names its reason, in the warning and so in the cause of the step.
reason_case() { # name, cargo error line (empty: none), python output (empty: passes), expected reason
  local dir="$work/reason" got
  rm -rf "$dir"
  mkdir -p "$dir/bin" "$dir/pre/$x86" "$dir/pre/$arm" "$dir/arm-raw"
  cp "$work/ship/bin/rustc" "$work/ship/bin/python3" "$dir/bin/"
  echo plain > "$dir/pre/$x86/semaffore"; echo plain > "$dir/pre/$arm/semaffore"
  if [[ -n "$2" ]]; then
    printf '#!/usr/bin/env bash\necho Compiling >&2\necho "%s" >&2\necho "error: could not compile" >&2\nexit 101\n' "$2" > "$dir/bin/cargo"
  else
    cp "$work/ship/bin/cargo" "$dir/bin/"
  fi
  if [[ -n "$3" ]]; then printf '#!/usr/bin/env bash\necho "%s" >&2\nexit 1\n' "$3" > "$dir/bin/python3"; fi
  chmod +x "$dir/bin/"*
  PATH="$dir/bin:$PATH" FAKE_FAIL=none FAKE_PRE="$dir/pre" FAKE_SYSROOT="$work/ship/sysroot" CARGO_TARGET_DIR="$dir/target" \
    GITHUB_STEP_SUMMARY="$dir/summary" GITHUB_OUTPUT="$dir/output" \
    "$here/pgo-step.sh" "$here/pgo-train.sh" ship "$dir/arm-raw" "$dir/pre" "$dir/unchecked" "$dir/aside" > "$dir/out" 2>&1 || true
  got=$(sed -n 's/^cause=//p' "$dir/output")
  if [[ "$got" == *"$x86: the profile-optimised build failed: $4; "* ]]; then
    ok "pgo ship reason: $1"
  else
    bad "pgo ship reason: $1 (cause '$got')"
  fi
}
reason_case "the first error line" "error[E0463]: cannot find crate" "" "error[E0463]: cannot find crate"
reason_case "without an error line, the last line" "" "the relay did not get ready" "the relay did not get ready"
ship_case "arm64 fails: amd64 ships optimised, arm64 plain" aarch64-unknown-linux-gnu fast none fast
ship_case "amd64 fails: arm64 still waits for its check, amd64 plain" x86_64-unknown-linux-gnu plain fast plain

# check-sbom.sh: an SBOM that holds the archive alone fails; one that lists the crates of the binary passes.
sbom() { # file, package names
  local file=$1
  shift
  printf '%s\n' "$@" | jq -R '{name: .}' | jq -s '{spdxVersion: "SPDX-2.3", packages: .}' > "$file"
}
sbom "$work/one.json" semaffore_0.0.0_Linux_x86_64.tar.gz
sbom "$work/no-tokio.json" archive axum serde
sbom "$work/near.json" archive axum serde tokio-util
sbom "$work/full.json" archive axum serde tokio
echo 'not json' > "$work/broken.json"
sbom_case() { # name, want status, files...
  local name=$1 want=$2 status=0
  shift 2
  "$here/check-sbom.sh" "$@" > "$work/sbom.log" 2>&1 || status=$?
  if [[ "$status" == "$want" ]]; then ok "check sbom: $name"; else bad "check sbom: $name (status $status: $(tail -n 1 "$work/sbom.log"))"; fi
}
sbom_case "lists the crates" 0 "$work/full.json"
sbom_case "one package, the archive itself" 1 "$work/one.json"
sbom_case "without tokio" 1 "$work/no-tokio.json"
sbom_case "a name that only starts as a crate" 1 "$work/near.json"
sbom_case "one of two fails" 1 "$work/full.json" "$work/one.json"
sbom_case "not a document" 1 "$work/broken.json"
sbom_case "a file that is not there" 1 "$work/none.json"
sbom_case "no file" 2

# --- coverage-report.py: the crate rows, the total without the test helpers, the files under 90% with their lines ----
mkdir -p "$work/cov"
{
  # nine of ten lines are run: 90% is not under 90%
  echo 'SF:/w/crates/a/src/full.rs'; for n in 1 2 3 4 5 6 7 8 9; do echo "DA:$n,1"; done; printf 'DA:10,0\nend_of_record\n'
  # 5 and 8 are one range (no code between them), 12 stands alone, 20-21 end the file
  printf 'SF:/w/crates/b/src/low.rs\nDA:4,2\nDA:5,0\nDA:8,0\nDA:9,1\nDA:12,0\nDA:13,1\nDA:20,0\nDA:21,0\nend_of_record\n'
  printf 'SF:/w/crates/semaffore-testhelpers/src/lib.rs\nDA:1,0\nDA:2,1\nend_of_record\n'
  printf 'SF:/w/fuzz/src/lib.rs\nDA:1,0\nend_of_record\n'
} > "$work/cov/full.info"
sed 's/^DA:4,2/DA:4,0/' "$work/cov/full.info" > "$work/cov/plain.info"
cat > "$work/cov/want" <<'WANT'
### Line coverage

| Crate | Lines | Covered | Without the emulator tests |
|---|---|---|---|
| a | 10 | 90.0% | 90.0% |
| b | 8 | 37.5% | 25.0% |
| semaffore-testhelpers (not in the total) | 2 | 50.0% | 50.0% |
| **total** | 18 | 66.6% | 61.1% |

### Files under 90%

| File | Lines | Covered | Uncovered lines |
|---|---|---|---|
| `crates/b/src/low.rs` | 8 | 37.5% | 5-8, 12, 20-21 |
WANT
if python3 "$here/coverage-report.py" "$work/cov/full.info" "$work/cov/plain.info" | diff "$work/cov/want" -; then
  ok "coverage-report: crates, total and the files under 90%"
else
  bad "coverage-report: the report differs"
fi
: > "$work/cov/empty.info"
if python3 "$here/coverage-report.py" "$work/cov/empty.info" > /dev/null 2>&1; then
  bad "coverage-report: a report with no line passes"
else
  ok "coverage-report: a report with no line is refused"
fi

echo "$pass passed, $failed failed"
[[ "$failed" -eq 0 ]]
