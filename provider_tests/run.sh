#!/usr/bin/env bash
# Run the provider suites against a debug build of the relay, one after another (`task provider-tests`, CI job
# provider-tests). A missing toolchain fails in CI and is skipped with a message elsewhere. Downloads are retried,
# tests never are. RELAY_BIN names another relay binary.
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
# the suites run from their own directories: a relative RELAY_BIN is from the caller's
if [ -n "${RELAY_BIN:-}" ]; then
  bin_dir=$(cd "$(dirname "$RELAY_BIN")" && pwd)
  RELAY_BIN=$bin_dir/$(basename "$RELAY_BIN")
fi
cd "$root"

# true when the command of a suite is there
have() {
  if command -v "$1" >/dev/null 2>&1; then
    return 0
  fi
  if [ "${CI:-}" = true ]; then
    echo "$1 is not installed" >&2
    exit 1
  fi
  echo "SKIPPED: the suite that needs $1, which is not installed" >&2
  return 1
}

retry() {
  local attempt
  for attempt in 1 2 3; do
    if "$@"; then
      return 0
    fi
    if [ "$attempt" -lt 3 ]; then
      sleep $((attempt * 10))
    fi
  done
  return 1
}

if [ -z "${RELAY_BIN:-}" ]; then
  cargo build --locked -p semaffore
  target=$(cargo metadata --locked --no-deps --format-version 1 | sed 's/.*"target_directory":"\([^"]*\)".*/\1/')
  RELAY_BIN=$target/debug/semaffore
fi
export RELAY_BIN

if have go; then
  (
    cd provider_tests/go
    export GOWORK=off
    retry go mod download
    go test -count=1 .
  )
fi

if have node && have npm; then
  for suite in ofrep-js-web ofrep-js-server; do
    (
      cd "provider_tests/$suite"
      retry npm ci --no-audit --no-fund
      npm test
    )
  done
fi

if have python3; then
  # the hashed lock is made for the Python of the CI job: an older one needs packages the lock does not hold
  if ! python3 -c 'import sys; sys.exit(sys.version_info < (3, 14))'; then
    echo "the Python suite needs Python 3.14 or newer, python3 is $(python3 --version)" >&2
    exit 1
  fi
  venv=$(mktemp -d)
  trap 'rm -rf "$venv"' EXIT
  python3 -m venv "$venv"
  retry "$venv/bin/pip" install --require-hashes --no-deps -r provider_tests/ofrep-python/requirements.txt
  (
    cd provider_tests/ofrep-python
    PYTHONDONTWRITEBYTECODE=1 "$venv/bin/python" -m pytest
  )
fi

if have java && have mvn; then
  (
    cd provider_tests/ofrep-java-tests
    maven() {
      mvn -B -s ../maven-settings.xml "$@"
    }
    # everything is downloaded first: a compile run with no test, and the surefire provider that only a test run asks for
    retry maven -q test -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false
    retry maven -q dependency:get -Dartifact=org.apache.maven.surefire:surefire-junit-platform:3.6.1
    maven -o test
  )
fi

if have dotnet; then
  for suite in ofrep-dotnet-tests dotnet-integration-tests; do
    (
      cd "provider_tests/$suite"
      export DOTNET_CLI_TELEMETRY_OPTOUT=1
      retry dotnet restore --locked-mode
      dotnet test --no-restore
    )
  done
fi
