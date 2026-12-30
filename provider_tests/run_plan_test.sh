#!/usr/bin/env bash
# What run.sh hands to each tool, read from its plan (`task provider-tests-plan`, CI job provider-tests): a setting is
# there when its variable is set, not there when it is not, and no value is ever printed. Which CA file a tool gets is
# read from a run with a stub in place of the tool. Needs no toolchain.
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
has "$unset_plan" '^plan: go mod download$' 'nothing set'
has "$unset_plan" '^plan: npm ci --no-audit --no-fund$' 'nothing set'
has "$unset_plan" '^plan: <work>/venv/bin/pip install --require-hashes' 'nothing set'
has "$unset_plan" '^plan: mvn -B -s \.\./maven-settings\.xml -q test' 'nothing set'
has "$unset_plan" '^plan: dotnet restore --locked-mode$' 'nothing set'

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
  for tool in 'cargo build' 'go mod' 'npm ci' '[^ ]*/pip install' 'dotnet restore'; do
    row "$name" "$proxy" "$tool" " $name=<set>.* $tool"
  done
  row "$name" "$proxy" 'mvn' ' mvn -B -s <work>/maven-settings\.xml '
  row "$name" "$proxy" 'loopback' ' NO_PROXY=<set> '
done
for name in NO_PROXY no_proxy; do
  row "$name" "$mark.example" 'go' " $name=<set>.* go mod"
done
for name in GOPROXY GONOSUMDB GONOSUMCHECK GOPRIVATE GOFLAGS; do
  row "$name" "https://$mark.example" 'go' " $name=<set>.* go mod"
done
for name in NPM_CONFIG_REGISTRY NPM_CONFIG_USERCONFIG; do
  row "$name" "/$mark/npm" 'npm' " $name=<set>.* npm ci"
done
for name in PIP_INDEX_URL PIP_EXTRA_INDEX_URL PIP_TRUSTED_HOST; do
  row "$name" "https://$user:$mark@mirror.example/simple" 'pip' " $name=<set>.*/pip install"
done
row MAVEN_SETTINGS "/$mark/settings.xml" 'mvn' ' mvn -B -s <set> '
row NUGET_CONFIG "/$mark/nuget.config" 'dotnet' ' dotnet restore --locked-mode --configfile <set>$'
for name in EXTRA_CA_BUNDLE SSL_CERT_FILE; do
  row "$name" "/$mark/ca.pem" 'go' ' SSL_CERT_FILE=<set>.* go mod'
  row "$name" "/$mark/ca.pem" 'npm' ' NODE_EXTRA_CA_CERTS=<set>.* npm ci'
  row "$name" "/$mark/ca.pem" 'pip' ' REQUESTS_CA_BUNDLE=<set> PIP_CERT=<set>.*/pip install'
  row "$name" "/$mark/ca.pem" 'mvn' ' MAVEN_OPTS=<set>.* mvn '
  row "$name" "/$mark/ca.pem" 'dotnet' ' SSL_CERT_FILE=<set>.* dotnet restore'
done

# the plan holds no value: which bundle a tool gets is read from a real run, with a go that only tells it
stubs=$(mktemp -d)
trap 'rm -rf "$stubs"' EXIT
for tool in bash dirname mktemp rm; do
  ln -s "$(command -v "$tool")" "$stubs/$tool"
done
cat >"$stubs/go" <<'STUB'
#!/usr/bin/env bash
echo "go trusts ${SSL_CERT_FILE##*/}"
STUB
chmod +x "$stubs/go"
: >"$stubs/extra.pem"
: >"$stubs/own.pem"

# trusted <file name> <what> [NAME=value]...
trusted() {
  local want=$1 what=$2 got
  shift 2
  got=$(env -i PATH="$stubs" RELAY_BIN=unused "$@" bash "$here/run.sh" 2>&1) || fail "$what: run.sh failed"
  has "$got" "^go trusts $want\$" "$what"
}
trusted extra.pem 'EXTRA_CA_BUNDLE alone' "EXTRA_CA_BUNDLE=$stubs/extra.pem"
trusted own.pem 'SSL_CERT_FILE of your own stays' "EXTRA_CA_BUNDLE=$stubs/extra.pem" "SSL_CERT_FILE=$stubs/own.pem"

# DRY_RUN=1 is the other spelling
got=$(env -i PATH="$PATH" DRY_RUN=1 bash "$here/run.sh")
[ "$got" = "$unset_plan" ] || fail 'DRY_RUN=1 and --print-plan differ'

if [ "$failed" -ne 0 ]; then
  exit 1
fi
echo "run.sh plan: ok"
