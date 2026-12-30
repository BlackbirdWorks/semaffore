#!/usr/bin/env bash
# Run the provider suites against a debug build of the relay (`task provider-tests`, CI job provider-tests): one relay,
# then each image of compose.yaml (BlackbirdWorks/ofrep-providers) one after another, then the web provider tests that
# need to control their own relays (ofrep-js-web). Every suite runs even after one failed. A missing tool fails in CI
# and is skipped with a message elsewhere. Downloads are retried, tests never are. RELAY_BIN names another relay
# binary. Result files go to target/provider-results, PROVIDER_RESULTS_DIR names another folder.
#
# Proxy, mirror and CA settings come from the environment (README.md, "Behind a proxy or a private mirror"). Their
# values may hold credentials: only names are printed. `--print-plan` (or DRY_RUN=1) runs nothing and prints each
# command that downloads or tests, with the settings it gets.
set -euo pipefail
# a traced run would print the values
set +x

dry=${DRY_RUN:-}
if [ "${1:-}" = --print-plan ]; then
  dry=1
fi

root=$(cd "$(dirname "$0")/.." && pwd)

proxy_names=(HTTP_PROXY HTTPS_PROXY NO_PROXY http_proxy https_proxy no_proxy)
npm_names=(NPM_CONFIG_REGISTRY NPM_CONFIG_USERCONFIG)
for name in "${proxy_names[@]}" EXTRA_CA_BUNDLE SSL_CERT_FILE PROVIDER_IMAGE_REGISTRY "${npm_names[@]}"; do
  if [ -n "${!name:-}" ]; then
    echo "using $name"
  fi
done

# the suites run from their own directories: a relative path is from the caller's
absolute() {
  case $1 in
    /*) printf '%s' "$1" ;;
    *) printf '%s/%s' "$PWD" "$1" ;;
  esac
}
if [ -n "${RELAY_BIN:-}" ]; then
  RELAY_BIN=$(absolute "$RELAY_BIN")
fi
if [ -n "${PROVIDER_RESULTS_DIR:-}" ]; then
  PROVIDER_RESULTS_DIR=$(absolute "$PROVIDER_RESULTS_DIR")
fi
for name in EXTRA_CA_BUNDLE SSL_CERT_FILE NPM_CONFIG_USERCONFIG; do
  if [ -n "${!name:-}" ]; then
    printf -v "$name" '%s' "$(absolute "${!name}")"
  fi
done

# one bundle, trusted by cargo and npm; what a tool's own variable already names stays
ca_bundle=${EXTRA_CA_BUNDLE:-${SSL_CERT_FILE:-}}
if [ -n "$ca_bundle" ]; then
  ca_name=EXTRA_CA_BUNDLE
  [ -n "${EXTRA_CA_BUNDLE:-}" ] || ca_name=SSL_CERT_FILE
  if [ -z "$dry" ]; then
    if [ ! -f "$ca_bundle" ] || [ ! -r "$ca_bundle" ]; then
      echo "$ca_name: no readable file" >&2
      exit 1
    fi
    # a binary file makes bash warn of its null bytes
    { text=$(<"$ca_bundle"); } 2>/dev/null
    if [[ $text != *'-----BEGIN CERTIFICATE-----'* ]]; then
      echo "$ca_name: no PEM certificate in the file (no BEGIN CERTIFICATE line)" >&2
      exit 1
    fi
  fi
  export SSL_CERT_FILE=${SSL_CERT_FILE:-$ca_bundle}
  export NODE_EXTRA_CA_CERTS=${NODE_EXTRA_CA_CERTS:-$ca_bundle}
fi

http_proxy_url=${HTTP_PROXY:-${http_proxy:-}}
https_proxy_url=${HTTPS_PROXY:-${https_proxy:-}}
# the web provider tests talk to relays on this machine: those requests never go through a proxy
if [ -n "$http_proxy_url$https_proxy_url" ]; then
  skip=${NO_PROXY:-${no_proxy:-}}
  # * means "no host goes through a proxy": curl and Python take it only as the whole value
  if [[ ,${skip// /}, != *,'*',* ]]; then
    skip=${skip:+$skip,}localhost,127.0.0.1,::1
  fi
  export NO_PROXY=$skip no_proxy=$skip
fi

cd "$root"

# print the command and the settings it reads, each value as <set>
plan() {
  local arg name line='plan:' registry=${PROVIDER_IMAGE_REGISTRY:-}
  registry=${registry%/}
  local -a names=()
  case $(basename "$1") in
    cargo) names=("${proxy_names[@]}" SSL_CERT_FILE CARGO_HTTP_PROXY CARGO_HTTP_CAINFO) ;;
    npm) names=("${proxy_names[@]}" NODE_EXTRA_CA_CERTS "${npm_names[@]}") ;;
  esac
  for name in ${names[@]+"${names[@]}"}; do
    if [ -n "${!name:-}" ]; then
      line+=" $name=<set>"
    fi
  done
  for arg in "$@"; do
    if [ -n "$registry" ] && [[ $arg == "$registry"/* ]]; then
      arg="<set>/${arg#"$registry"/}"
    fi
    line+=" $arg"
  done
  echo "$line"
}

# every command that downloads or tests goes through here
run() {
  if [ -n "$dry" ]; then
    plan "$@"
  else
    "$@"
  fi
}

# true when the command of a suite is there
have() {
  if [ -n "$dry" ] || command -v "$1" >/dev/null 2>&1; then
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

work='<work>'
relay_pid=''
failed=()

# SIGTERM, so that the relay ends by itself (and writes its coverage profile)
stop_relay() {
  local tick
  [ -n "$relay_pid" ] || return 0
  kill -TERM "$relay_pid" 2>/dev/null || true
  for ((tick = 0; tick < 100; tick++)); do
    kill -0 "$relay_pid" 2>/dev/null || break
    sleep 0.1
  done
  if kill -0 "$relay_pid" 2>/dev/null; then
    kill -KILL "$relay_pid" 2>/dev/null || true
    echo "the relay did not exit after SIGTERM and was killed" >&2
    failed+=(relay-stop)
  fi
  wait "$relay_pid" 2>/dev/null || true
  relay_pid=''
}

cleanup() {
  stop_relay
  rm -rf "$work"
}

# The file store of the relay the images test: the scenario flags, the flags of the GO Feature Flag suites and the
# segment rule, each under a key of its own.
write_store() {
  local tests=provider_tests store=$work/store
  mkdir -p "$store/flags" "$store/flagsets" "$store/segments"
  cp "$tests/ofrep-scenarios/store/flags/integration.yaml" "$store/flags/"
  cp "$tests/ofrep-scenarios/store/flagsets/integration.yaml" "$store/flagsets/"
  cp "$tests/flags.yaml" "$store/flags/provider.yaml"
  printf 'name: provider\napiKeys: [%s]\nflags:\n  - {key: flags/provider.yaml}\n' "$RELAY_FLAGS_API_KEY" \
    >"$store/flagsets/provider.yaml"
  cp "$tests/segments/flags.yaml" "$store/flags/segments.yaml"
  cp "$tests/segments/segments.yaml" "$store/segments/segments.yaml"
  printf 'name: segments\napiKeys: [%s]\nflags:\n  - {key: flags/segments.yaml}\nsegments:\n  - {key: segments/segments.yaml}\n' \
    "$RELAY_SEGMENTS_API_KEY" >"$store/flagsets/segments.yaml"
}

# Start the relay on two free ports and wait until it is ready. It sets RELAY_URL.
start_relay() {
  local port ops tick name attempt log=$work/relay.log
  local -a clean=()
  # variables that would override the bootstrap file or export traces
  for name in $(compgen -e); do
    case $name in
      SEMAPHORE_* | OTEL_*) clean+=(-u "$name") ;;
    esac
  done
  for attempt in 1 2 3; do
    port=$((20000 + RANDOM % 10000))
    ops=$((port + 10000))
    sed -e "s|address: \":1031\"|address: \":$port\"|" -e "s|address: \":2031\"|address: \":$ops\"|" \
      -e "s|path: ./openfeature/provider_tests/store|path: $work/store|" -e 's|pollInterval: 1s|pollInterval: 1h|' \
      provider_tests/bootstrap.yaml >"$work/bootstrap.yaml"
    env ${clean[@]+"${clean[@]}"} SEMAPHORE_CONFIG="$work/bootstrap.yaml" "$RELAY_BIN" >"$log" 2>&1 &
    relay_pid=$!
    for ((tick = 0; tick < 400; tick++)); do
      kill -0 "$relay_pid" 2>/dev/null || break
      # /readyz answers for this process only once it logged the addresses it listens on
      if grep -qF "\"address\":\":$port\"" "$log" && grep -qF "\"address\":\":$ops\"" "$log" &&
        curl --noproxy '*' -fsS -o /dev/null --max-time 5 "http://127.0.0.1:$ops/readyz" 2>/dev/null; then
        export RELAY_URL=http://127.0.0.1:$port
        return 0
      fi
      sleep 0.05
    done
    # only a port taken by another process is worth another start
    if ! grep -qF 'Address already in use' "$log"; then
      break
    fi
    stop_relay
  done
  echo "relay not ready (attempt $attempt):" >&2
  cat "$log" >&2
  exit 1
}

# run_image <image reference of compose.yaml>
run_image() {
  local image=$1 name suites='' out
  name=${image%@*}
  name=${name##*/}
  name=${name%:*}
  if [ -n "${PROVIDER_IMAGE_REGISTRY:-}" ]; then
    image=${PROVIDER_IMAGE_REGISTRY%/}/${image#*/}
  fi
  # the segments suite of the Go image is off unless it is asked for
  if [ "$name" = go ]; then
    suites='ofrep goff segments'
  fi
  out=$results/$name
  if [ -z "$dry" ]; then
    rm -rf "$out"
    mkdir -p "$out"
  fi
  echo "== image $name"
  if ! retry run docker pull --quiet "$image"; then
    failed+=("$name")
    return
  fi
  # the relay is on this machine: a proxy that Docker is configured to set must not be used for it
  if ! run docker run --rm --pull never --network host --user "$(id -u):$(id -g)" \
    -e RELAY_URL -e RELAY_API_KEY -e RELAY_FLAGS_API_KEY -e RELAY_SEGMENTS_API_KEY \
    -e NO_PROXY=localhost,127.0.0.1,::1 -e no_proxy=localhost,127.0.0.1,::1 ${suites:+-e "SUITES=$suites"} \
    -v "$root/provider_tests/ofrep-scenarios:/scenarios:ro" -v "$out:/results" "$image" </dev/null; then
    failed+=("$name")
  fi
}

results=${PROVIDER_RESULTS_DIR:-$root/target/provider-results}
if [ -z "$dry" ]; then
  work=$(mktemp -d)
  trap cleanup EXIT
  trap 'exit 130' INT TERM
fi

if [ -z "${RELAY_BIN:-}" ]; then
  # the relay alone, so with the features of the product: selecting a test target would turn on the features of the
  # dev-dependencies, and the suites would test another relay than the one that ships
  run cargo build --locked -p semaffore --bin semaffore
  if [ -z "$dry" ]; then
    target=$(cargo metadata --locked --no-deps --format-version 1 | jq -r .target_directory)
    RELAY_BIN=$target/debug/semaffore
  fi
fi
export RELAY_BIN=${RELAY_BIN:-}

if have docker; then
  # the scenario key is the one of the committed store; the other two are test values of this run
  RELAY_API_KEY=$(sed -n 's/^apiKeys: \[\(.*\)\]$/\1/p' provider_tests/ofrep-scenarios/store/flagsets/integration.yaml)
  RELAY_FLAGS_API_KEY=$(printf 'cHJvdmlkZXItZmxhZ3M=' | base64 -d)
  RELAY_SEGMENTS_API_KEY=$(printf 'cHJvdmlkZXItc2VnbWVudHM=' | base64 -d)
  export RELAY_API_KEY RELAY_FLAGS_API_KEY RELAY_SEGMENTS_API_KEY
  export RELAY_URL='<relay>'
  if [ -z "$dry" ]; then
    write_store
    start_relay
  fi
  # compose.yaml holds the pins, where Dependabot reads them
  for image in $(sed -n 's/^ *image: *//p' provider_tests/compose.yaml); do
    run_image "$image"
  done
  stop_relay
fi

# these start and publish to relays of their own, which the images cannot: the sequences, context change, eventStreams
if have node && have npm; then
  if ! (
    cd provider_tests/ofrep-js-web
    retry run npm ci --no-audit --no-fund && run npm test
  ); then
    failed+=(ofrep-js-web)
  fi
fi

if [ ${#failed[@]} -ne 0 ]; then
  echo "FAILED: ${failed[*]}" >&2
  exit 1
fi
