#!/usr/bin/env bash
# What run.sh hands to each tool, read from its plan (`task provider-tests-plan`, CI job provider-tests): a setting is
# there when its variable is set, not there when it is not, and no value is ever printed. Which CA file a tool gets is
# read from a run with a stub in place of the tool. The Maven settings are read from a real run with stubs for java and mvn. Needs
# no toolchain.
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
# a PEM line is enough where no tool reads the bundle
printf '%s\n' '-----BEGIN CERTIFICATE-----' >"$stubs/extra.pem"
printf '%s\n' '-----BEGIN CERTIFICATE-----' >"$stubs/own.pem"

# trusted <file name> <what> [NAME=value]...
trusted() {
  local want=$1 what=$2 got
  shift 2
  got=$(env -i PATH="$stubs" RELAY_BIN=unused "$@" bash "$here/run.sh" 2>&1) || fail "$what: run.sh failed"
  has "$got" "^go trusts $want\$" "$what"
}
trusted extra.pem 'EXTRA_CA_BUNDLE alone' "EXTRA_CA_BUNDLE=$stubs/extra.pem"
trusted own.pem 'SSL_CERT_FILE of your own stays' "EXTRA_CA_BUNDLE=$stubs/extra.pem" "SSL_CERT_FILE=$stubs/own.pem"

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
cat >"$stubs/go" <<'STUB'
#!/usr/bin/env bash
echo "go skips <${NO_PROXY-unset}> <${no_proxy-unset}>"
STUB
skipped() {
  local what=$1 want=$2 got
  shift 2
  got=$(env -i PATH="$stubs" RELAY_BIN=unused HTTPS_PROXY=http://proxy.example:3128 "$@" bash "$here/run.sh" 2>&1) ||
    fail "$what: run.sh failed"
  grep -qxF -e "go skips <$want> <$want>" <<<"$got" || fail "$what: another NO_PROXY"
}
loopback=localhost,127.0.0.1,::1
ln -s "$(command -v grep)" "$stubs/grep"
skipped 'NO_PROXY=*' '*' 'NO_PROXY=*'
skipped 'no_proxy=*' '*' 'no_proxy=*'
skipped '* as one entry' 'a.example, *' 'NO_PROXY=a.example, *'
skipped 'an empty NO_PROXY' "$loopback" NO_PROXY=
skipped 'NO_PROXY with loopback' "$loopback,$loopback" "NO_PROXY=$loopback"
skipped 'a *. domain is no *' "*.a.example,$loopback" 'NO_PROXY=*.a.example'

# the Maven settings are written by a real run only: a mvn stub keeps the file it was handed and what it names
for tool in cp find sed tr; do
  ln -s "$(command -v "$tool")" "$stubs/$tool"
done
rm "$stubs/go"
cat >"$stubs/java" <<'STUB'
#!/usr/bin/env bash
exit 0
STUB
cat >"$stubs/mvn" <<'STUB'
#!/usr/bin/env bash
# run.sh calls: mvn -B -s <settings> ...
here=${BASH_SOURCE[0]%/*}
cp "$3" "$here/settings.xml"
find "$3" -perm 600 >"$here/private"
for kind in HTTPS HTTP; do
  host=SEMAFFORE_PROXY_${kind}_HOST user=SEMAFFORE_PROXY_${kind}_USER word=SEMAFFORE_PROXY_${kind}_PASSWORD
  if [ -n "${!host:-}" ]; then
    echo "$kind host=${!host} user=${!user:-} word=${!word:-}"
  fi
done >"$here/named"
echo "${SEMAFFORE_PROXY_SKIP:-}" >"$here/skip"
STUB
chmod +x "$stubs/java" "$stubs/mvn"
mkdir "$stubs/tmp"
# built from parts: no literal here has the shape of a credential
word=$mark$(printf '%s' word)

# maven [NAME=value]...: a run of run.sh up to Maven, its output
maven() {
  rm -f "$stubs/settings.xml" "$stubs/private" "$stubs/named"
  env -i PATH="$stubs" TMPDIR="$stubs/tmp" RELAY_BIN=unused "$@" bash "$here/run.sh" 2>&1
}

# cleared <what>: the work folder, with the settings in it, is gone
cleared() {
  [ -z "$(find "$stubs/tmp" -mindepth 1)" ] || fail "$1: the work folder stayed"
}

# written <NAME> <URL> <port> <host> <user> <word>: the settings Maven gets for this proxy
written() {
  local what="Maven settings of $1 with port $3 and host $4" kind=${1%_*} got file named
  kind=$(printf '%s' "$kind" | tr '[:lower:]' '[:upper:]')
  got=$(maven "$1=$2") || fail "$what: run.sh failed"
  lacks "$got" "$mark" "$what: a value was printed"
  cleared "$what"
  if [ ! -f "$stubs/settings.xml" ]; then
    fail "$what: mvn got no file"
    return
  fi
  file=$(<"$stubs/settings.xml")
  named=$(<"$stubs/named")
  has "$file" "<port>$3</port>" "$what"
  has "$file" "<host>\\\$\{env\.SEMAFFORE_PROXY_${kind}_HOST\}</host>" "$what"
  lacks "$file" "$mark|$user" "$what: a value is in the file"
  [ -s "$stubs/private" ] || fail "$what: others can read the file"
  [ "$named" = "$kind host=$4 user=$5 word=$6" ] || fail "$what: the variables of the file hold other values"
  if [ -n "$5" ]; then
    has "$file" "<password>\\\$\{env\.SEMAFFORE_PROXY_${kind}_PASSWORD\}</password>" "$what"
  else
    lacks "$file" '<username>|<password>' "$what"
  fi
}

host=$mark.example
for name in HTTP_PROXY HTTPS_PROXY http_proxy https_proxy; do
  written "$name" "http://$user:$word@$host:3128" 3128 "$host" "$user" "$word"
done
written HTTPS_PROXY "http://$host:3128/" 3128 "$host" '' ''
written HTTPS_PROXY "$host:3128" 3128 "$host" '' ''
# no port: the one of the scheme of the URL
written HTTPS_PROXY "http://$host" 80 "$host" '' ''
written HTTPS_PROXY "$host:" 80 "$host" '' ''
# @, : , / and % of a user or password are percent-encoded
written HTTPS_PROXY "http://$user%40corp:$word%40%3A%2F%25@$host:8080" 8080 "$host" "$user@corp" "$word@:/%"
written HTTPS_PROXY "http://[2001:db8::1]:3128" 3128 '2001:db8::1' '' ''
written HTTPS_PROXY "http://$user:$word@[2001:db8::1]" 80 '2001:db8::1' "$user" "$word"

# refused <URL> <message>: the run stops before Maven and names the variable, not its value
refused() {
  local what="Maven settings refused: $2" got
  if got=$(maven "HTTPS_PROXY=$1"); then
    fail "$what: run.sh passed"
  fi
  has "$got" "^HTTPS_PROXY: $2" "$what"
  lacks "$got" "$mark" "$what: a value was printed"
  [ ! -e "$stubs/settings.xml" ] || fail "$what: mvn ran"
  cleared "$what"
}

# Maven speaks plain HTTP to a proxy
refused "https://$host/" 'Maven cannot reach a proxy over TLS'
refused "HTTPS://$user:$word@$host:3128" 'Maven cannot reach a proxy over TLS'
# another scheme is not an HTTP proxy
refused "socks5://$user:$word@$host:1080" 'Maven speaks only HTTP to a proxy'
refused "http://$host:$word" 'the port is not a number'
refused "http://$host:65536" 'the port is not a number'
refused "http://$host:0" 'the port is not a number'
refused "http://2001:db8::1:3128" 'an IPv6 host needs brackets'
refused "http://[$host:3128" 'an IPv6 host needs brackets'
refused "http://$user:$word@:3128" 'no host'
refused "http://$user:12/$word@$host:3128" 'a / in a user or password is written %2F'
refused "http://$user:$word%zz@$host:3128" 'a % is followed by two hex digits'

# non_proxy <NO_PROXY> <nonProxyHosts>: Maven matches a whole host name, the other tools a domain and what is below it
local_hosts='localhost|*.localhost|127.0.0.1|::1'
non_proxy() {
  local got
  got=$(maven HTTPS_PROXY=http://proxy.example:3128 "NO_PROXY=$1") || fail "nonProxyHosts of $1: run.sh failed: $got"
  [ "$(<"$stubs/skip")" = "$2" ] || fail "nonProxyHosts of $1 are $(<"$stubs/skip")"
}
non_proxy '' "$local_hosts"
non_proxy 'googleapis.com' "googleapis.com|*.googleapis.com|$local_hosts"
non_proxy '.a.example, *.b.example,,10.1.2.3,10.0.0.0/8,[::2],c.example:80' \
  "*.a.example|*.b.example|10.1.2.3|10.0.0.0/8|[::2]|c.example:80|$local_hosts"
non_proxy '*' '*'

# Java takes the certificates through keytool: a refusal of keytool is shown, with the variable
mkdir -p "$stubs/jdk/lib/security"
: >"$stubs/jdk/lib/security/cacerts"
cat >"$stubs/java" <<STUB
#!/usr/bin/env bash
echo '    java.home = $stubs/jdk' >&2
STUB
cat >"$stubs/keytool" <<'STUB'
#!/usr/bin/env bash
echo 'keytool error: not a certificate'
exit 1
STUB
chmod +x "$stubs/keytool"
for tool in awk base64 basename chmod; do
  ln -s "$(command -v "$tool")" "$stubs/$tool"
done
if got=$(maven "EXTRA_CA_BUNDLE=$stubs/extra.pem"); then
  fail 'keytool refuses a certificate: run.sh passed'
fi
has "$got" '^EXTRA_CA_BUNDLE: ' 'keytool refuses a certificate'
has "$got" '^keytool error: not a certificate$' 'what keytool said'

# DRY_RUN=1 is the other spelling
got=$(env -i PATH="$PATH" DRY_RUN=1 bash "$here/run.sh")
[ "$got" = "$unset_plan" ] || fail 'DRY_RUN=1 and --print-plan differ'

if [ "$failed" -ne 0 ]; then
  exit 1
fi
echo "run.sh plan: ok"
