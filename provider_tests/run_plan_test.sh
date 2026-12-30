#!/usr/bin/env bash
# What run.sh runs and hands to each tool, read from its plan (`task provider-tests-plan`, CI job provider-tests): a
# setting is there when its variable is set, not there when it is not, and no value is ever printed. Which CA file npm
# gets, and what is left out of the proxy, is read from a run with a stub in place of npm. Needs no toolchain.
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
# every value below holds it, so that one search finds a printed value
mark=planmarker
user=someone
proxy="http://$user:$mark@proxy.example:3128"
failed=0

# plan [NAME=value]...: the plan of run.sh with these variables and no other
plan() {
  env -i PATH="$PATH" "$@" bash "$here/run.sh" --print-plan 2>&1
}

fail() {
  echo "FAILED: $1" >&2
  failed=1
}

# has <plan> <pattern> <what>
has() {
  grep -qE -e "$2" <<<"$1" || fail "$3: no line matches $2"
}

# lacks <plan> <pattern> <what>
lacks() {
  if grep -qE -e "$2" <<<"$1"; then
    fail "$3: a line matches $2"
  fi
}

unset_plan=$(plan)
lacks "$unset_plan" '<set>|^using ' 'nothing set'
has "$unset_plan" '^plan: cargo build --locked -p semaffore --bin semaffore$' 'nothing set'
has "$unset_plan" '^plan: npm ci --no-audit --no-fund$' 'nothing set'

# every image of compose.yaml is pinned by tag and digest, is pulled and is run with the scenarios read-only
pins=$(sed -n 's/^ *image: *//p' "$here/compose.yaml")
count=0
for image in $pins; do
  count=$((count + 1))
  [[ $image =~ ^ghcr\.io/blackbirdworks/ofrep-providers/[a-z-]+:[A-Za-z0-9._-]+@sha256:[0-9a-f]{64}$ ]] ||
    fail "not pinned by tag and digest: $image"
  has "$unset_plan" "^plan: docker pull --quiet $image\$" 'nothing set'
  has "$unset_plan" "^plan: docker run .*/ofrep-scenarios:/scenarios:ro .* $image\$" 'nothing set'
done
[ "$count" -eq 9 ] || fail "compose.yaml names $count images, not 9"
has "$unset_plan" '^plan: docker run .* SUITES=ofrep goff segments .*/go:' 'the segments suite of go'

# row <NAME> <value> <command> <pattern that only the plan with NAME has>
row() {
  local got
  got=$(plan "$1=$2")
  has "$got" "^using $1\$" "$1"
  has "$got" "^plan:.*$4" "$1 given to $3"
  lacks "$unset_plan" "^plan:.*$4" "$1 unset"
  lacks "$got" "$mark" "$1 printed its value"
}

for name in HTTP_PROXY HTTPS_PROXY http_proxy https_proxy; do
  for tool in 'cargo build' 'npm ci'; do
    row "$name" "$proxy" "$tool" " $name=<set>.* $tool"
  done
  row "$name" "$proxy" 'loopback' ' NO_PROXY=<set> '
  # the images reach a relay on this machine: they get no proxy
  lacks "$(plan "$name=$proxy")" "^plan:.* $name=.* docker " "$name given to docker"
done
for name in NO_PROXY no_proxy; do
  row "$name" "$mark.example" 'npm' " $name=<set>.* npm ci"
done
for name in NPM_CONFIG_REGISTRY NPM_CONFIG_USERCONFIG; do
  row "$name" "/$mark/npm" 'npm' " $name=<set>.* npm ci"
done
for name in EXTRA_CA_BUNDLE SSL_CERT_FILE; do
  row "$name" "/$mark/ca.pem" 'npm' ' NODE_EXTRA_CA_CERTS=<set>.* npm ci'
  row "$name" "/$mark/ca.pem" 'cargo' ' SSL_CERT_FILE=<set>.* cargo build'
done
row PROVIDER_IMAGE_REGISTRY "$mark.example/proxy/" 'docker' \
  ' docker pull --quiet <set>/blackbirdworks/ofrep-providers/go:'

# the plan holds no value: which bundle npm gets is read from a real run, with an npm that only tells it. There is no
# docker on this PATH, so the images are skipped.
stubs=$(mktemp -d)
trap 'rm -rf "$stubs"' EXIT
for tool in bash dirname mktemp rm; do
  ln -s "$(command -v "$tool")" "$stubs/$tool"
done
printf '%s\n' '#!/usr/bin/env bash' 'exit 0' >"$stubs/node"
cat >"$stubs/npm" <<'STUB'
#!/usr/bin/env bash
echo "npm trusts ${NODE_EXTRA_CA_CERTS##*/}"
STUB
chmod +x "$stubs/node" "$stubs/npm"

# a PEM line is enough where no tool reads the bundle
printf '%s\n' '-----BEGIN CERTIFICATE-----' >"$stubs/extra.pem"
printf '%s\n' '-----BEGIN CERTIFICATE-----' >"$stubs/own.pem"

# trusted <file name> <what> [NAME=value]...
trusted() {
  local want=$1 what=$2 got
  shift 2
  got=$(env -i PATH="$stubs" RELAY_BIN=unused "$@" bash "$here/run.sh" 2>&1) || fail "$what: run.sh failed"
  has "$got" "^npm trusts $want\$" "$what"
}
trusted extra.pem 'EXTRA_CA_BUNDLE alone' "EXTRA_CA_BUNDLE=$stubs/extra.pem"
trusted own.pem 'NODE_EXTRA_CA_CERTS of your own stays' "EXTRA_CA_BUNDLE=$stubs/extra.pem" "NODE_EXTRA_CA_CERTS=$stubs/own.pem"

# bad_bundle <NAME> <path> <what>: the run stops before any tool and names the variable, not its value
bad_bundle() {
  local got
  if got=$(env -i PATH="$stubs" RELAY_BIN=unused "$1=$2" bash "$here/run.sh" 2>&1); then
    fail "$3 in $1: run.sh passed"
  fi
  has "$got" "^$1: " "$3 in $1"
  lacks "$got" "$mark|trusts|null byte" "$3 in $1"
}
mkdir "$stubs/$mark.dir"
printf '0\202\000%s' "$mark" >"$stubs/$mark.der"
for name in EXTRA_CA_BUNDLE SSL_CERT_FILE; do
  bad_bundle "$name" "$stubs/$mark.missing" 'a missing bundle'
  bad_bundle "$name" "$stubs/$mark.dir" 'a folder as bundle'
  bad_bundle "$name" "$stubs/$mark.der" 'a bundle that is not PEM'
done

# skipped <what> <NO_PROXY the tool gets> [NAME=value]...: what a tool is told not to send through the proxy
cat >"$stubs/npm" <<'STUB'
#!/usr/bin/env bash
echo "npm skips <${NO_PROXY-unset}> <${no_proxy-unset}>"
STUB
skipped() {
  local what=$1 want=$2 got
  shift 2
  got=$(env -i PATH="$stubs" RELAY_BIN=unused HTTPS_PROXY=http://proxy.example:3128 "$@" bash "$here/run.sh" 2>&1) ||
    fail "$what: run.sh failed"
  grep -qxF -e "npm skips <$want> <$want>" <<<"$got" || fail "$what: another NO_PROXY"
}
loopback=localhost,127.0.0.1,::1
ln -s "$(command -v grep)" "$stubs/grep"
skipped 'NO_PROXY=*' '*' 'NO_PROXY=*'
skipped 'no_proxy=*' '*' 'no_proxy=*'
skipped '* as one entry' 'a.example, *' 'NO_PROXY=a.example, *'
skipped 'an empty NO_PROXY' "$loopback" NO_PROXY=
skipped 'NO_PROXY with loopback' "$loopback,$loopback" "NO_PROXY=$loopback"
skipped 'a *. domain is no *' "*.a.example,$loopback" 'NO_PROXY=*.a.example'


# DRY_RUN=1 is the other spelling
got=$(env -i PATH="$PATH" DRY_RUN=1 bash "$here/run.sh")
[ "$got" = "$unset_plan" ] || fail 'DRY_RUN=1 and --print-plan differ'

if [ "$failed" -ne 0 ]; then
  exit 1
fi
echo "run.sh plan: ok"
