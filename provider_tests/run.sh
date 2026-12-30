#!/usr/bin/env bash
# Run the provider suites against a debug build of the relay, one after another (`task provider-tests`, CI job
# provider-tests). A missing toolchain fails in CI and is skipped with a message elsewhere. Downloads are retried,
# tests never are. RELAY_BIN names another relay binary.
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
go_names=(GOPROXY GONOSUMDB GONOSUMCHECK GOPRIVATE GOFLAGS)
pip_names=(PIP_INDEX_URL PIP_EXTRA_INDEX_URL PIP_TRUSTED_HOST)
npm_names=(NPM_CONFIG_REGISTRY NPM_CONFIG_USERCONFIG)
for name in "${proxy_names[@]}" EXTRA_CA_BUNDLE SSL_CERT_FILE MAVEN_SETTINGS NUGET_CONFIG "${go_names[@]}" \
  "${pip_names[@]}" "${npm_names[@]}"; do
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
for name in EXTRA_CA_BUNDLE SSL_CERT_FILE MAVEN_SETTINGS NUGET_CONFIG NPM_CONFIG_USERCONFIG; do
  if [ -n "${!name:-}" ]; then
    printf -v "$name" '%s' "$(absolute "${!name}")"
  fi
done

# one bundle, trusted by every toolchain; what a toolchain's own variable already names stays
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
  export REQUESTS_CA_BUNDLE=${REQUESTS_CA_BUNDLE:-$ca_bundle}
  export PIP_CERT=${PIP_CERT:-$ca_bundle}
fi

http_proxy_url=${HTTP_PROXY:-${http_proxy:-}}
https_proxy_url=${HTTPS_PROXY:-${https_proxy:-}}
# the suites talk to relays on this machine: those requests never go through a proxy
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
  local name arg line='plan:'
  local -a names=("${proxy_names[@]}")
  case $(basename "$1") in
    cargo) names+=(SSL_CERT_FILE CARGO_HTTP_PROXY CARGO_HTTP_CAINFO) ;;
    go) names+=(SSL_CERT_FILE "${go_names[@]}") ;;
    npm) names+=(NODE_EXTRA_CA_CERTS "${npm_names[@]}") ;;
    pip | python) names+=(SSL_CERT_FILE REQUESTS_CA_BUNDLE PIP_CERT "${pip_names[@]}") ;;
    mvn) names+=(MAVEN_OPTS) ;;
    dotnet) names+=(SSL_CERT_FILE) ;;
  esac
  for name in "${names[@]}"; do
    if [ -n "${!name:-}" ]; then
      line+=" $name=<set>"
    fi
  done
  for arg in "$@"; do
    if [ -n "${MAVEN_SETTINGS:-}" ] && [ "$arg" = "$MAVEN_SETTINGS" ]; then
      arg='<set>'
    elif [ -n "${NUGET_CONFIG:-}" ] && [ "$arg" = "$NUGET_CONFIG" ]; then
      arg='<set>'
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

if [ -n "$dry" ]; then
  work='<work>'
else
  work=$(mktemp -d)
  trap 'rm -rf "$work"' EXIT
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

if have go; then
  (
    cd provider_tests/go
    export GOWORK=off
    retry run go mod download
    run go test -count=1 .
  )
fi

if have node && have npm; then
  for suite in ofrep-js-web ofrep-js-server js-provider; do
    (
      cd "provider_tests/$suite"
      retry run npm ci --no-audit --no-fund
      run npm test
    )
  done
fi

# the hashed lock is made for the Python of the CI job: an older one needs packages the lock does not hold
have_new_python() {
  if [ -n "$dry" ]; then
    return 0
  fi
  have python3 || return 1
  if python3 -c 'import sys; sys.exit(sys.version_info < (3, 14))'; then
    return 0
  fi
  local found
  found=$(python3 --version)
  if [ "${CI:-}" = true ]; then
    echo "the Python suite needs Python 3.14 or newer, python3 is $found" >&2
    exit 1
  fi
  echo "SKIPPED: the Python suite needs Python 3.14 or newer, python3 is $found" >&2
  return 1
}

if have_new_python; then
  venv=$work/venv
  if [ -z "$dry" ]; then
    python3 -m venv "$venv"
  fi
  retry run "$venv/bin/pip" install --require-hashes --no-deps -r provider_tests/ofrep-python/requirements.txt
  (
    cd provider_tests/ofrep-python
    PYTHONDONTWRITEBYTECODE=1 run "$venv/bin/python" -m pytest
  )
fi

# Java reads no PEM bundle: a copy of its own trust store takes each certificate of the bundle
java_trust() {
  local home store cert said
  # the public default password of the Java trust store, kept in base64 like every value of that shape
  local word
  word=$(printf 'Y2hhbmdlaXQ=' | base64 -d)
  home=$(java -XshowSettings:properties -version 2>&1 | sed -n 's/^ *java\.home = //p')
  store=$work/truststore
  cp "$home/lib/security/cacerts" "$store"
  chmod u+w "$store"
  awk -v dir="$work" '/-----BEGIN CERTIFICATE-----/ { out = dir "/ca-" ++n ".pem" }
    out { print >out }
    /-----END CERTIFICATE-----/ { close(out); out = "" }' "$ca_bundle"
  for cert in "$work"/ca-*.pem; do
    # keytool prints its errors to standard output
    if ! said=$(keytool -importcert -noprompt -keystore "$store" -storepass "$word" \
      -alias "extra-$(basename "$cert" .pem)" -file "$cert" 2>&1); then
      echo "$ca_name: keytool cannot import a certificate of the file" >&2
      echo "$said" >&2
      exit 1
    fi
  done
  export MAVEN_OPTS="${MAVEN_OPTS:-} -Djavax.net.ssl.trustStore=$store -Djavax.net.ssl.trustStorePassword=$word"
}

# %xx of a proxy URL
decode() {
  local text=${1//\\/\\\\}
  printf '%b' "${text//\%/\\x}"
}

# proxy_refused <variable> <reason>: names the variable, never its value
proxy_refused() {
  echo "$1: $2" >&2
  exit 1
}

# Maven reads no proxy variable. The generated settings name environment variables for the host, the user and the
# password, so that none of them is written to a file. The port is written as it is: Maven reads it as a number before
# it fills in a variable, and it is no secret.
# proxy_entry <http|https> <variable that holds the URL>
proxy_entry() {
  local kind=$1 name=$2 url rest user='' word='' host port='' prefix
  local broken='%($|[^0-9A-Fa-f]|[0-9A-Fa-f]($|[^0-9A-Fa-f]))'
  url=${!name}
  # a scheme is read in any case; without one the URL is an HTTP proxy
  if [[ $url == *://* ]]; then
    case $(printf '%s' "${url%%://*}" | tr '[:upper:]' '[:lower:]') in
      http) ;;
      https) proxy_refused "$name" 'Maven cannot reach a proxy over TLS: use an http:// URL, or your own MAVEN_SETTINGS' ;;
      *) proxy_refused "$name" 'Maven speaks only HTTP to a proxy: use an http:// URL, or your own MAVEN_SETTINGS' ;;
    esac
  fi
  rest=${url#*://}
  if [[ $rest == */*@* ]]; then
    proxy_refused "$name" 'a / in a user or password is written %2F'
  fi
  url=${rest%%/*}
  if [[ $url == *@* ]]; then
    user=${url%@*}
    url=${url##*@}
    if [[ $user =~ $broken ]]; then
      proxy_refused "$name" 'a % is followed by two hex digits'
    fi
    if [[ $user == *:* ]]; then
      word=$(decode "${user#*:}")
    fi
    user=$(decode "${user%%:*}")
  fi
  if [[ $url =~ ^\[([^][]*)\](:(.*))?$ ]]; then
    host=${BASH_REMATCH[1]}
    port=${BASH_REMATCH[3]}
  elif [[ $url == *:*:* || $url == *[][]* ]]; then
    proxy_refused "$name" 'an IPv6 host needs brackets'
  else
    host=${url%%:*}
    if [[ $url == *:* ]]; then
      port=${url#*:}
    fi
  fi
  if [ -z "$host" ]; then
    proxy_refused "$name" 'no host'
  fi
  port=${port:-80}
  if ! [[ $port =~ ^[0-9]{1,5}$ ]] || ((10#$port < 1 || 10#$port > 65535)); then
    proxy_refused "$name" 'the port is not a number from 1 to 65535'
  fi
  prefix=SEMAFFORE_PROXY_$(printf '%s' "$kind" | tr '[:lower:]' '[:upper:]')
  export "${prefix}_HOST=$host" "${prefix}_USER=$user" "${prefix}_PASSWORD=$word"
  printf '<proxy><id>env-%s</id><protocol>%s</protocol><host>${env.%s_HOST}</host><port>%s</port>' \
    "$kind" "$kind" "$prefix" "$port"
  if [ -n "$user" ]; then
    printf '<username>${env.%s_USER}</username><password>${env.%s_PASSWORD}</password>' "$prefix" "$prefix"
  fi
  printf '<nonProxyHosts>${env.SEMAFFORE_PROXY_SKIP}</nonProxyHosts></proxy>\n'
}

# the settings of the repository with the proxies of the environment
maven_proxy_settings() {
  local entry skip=''
  local -a entries
  # Maven matches a whole host name, and writes "every host below" as *.domain; the other tools take a domain for
  # itself and what is below it
  IFS=', ' read -ra entries <<<"$NO_PROXY"
  for entry in "${entries[@]}"; do
    case $entry in
      '') continue ;;
      .*) entry="*$entry" ;;
      *'*'* | *:*) ;;                        # a pattern, an IPv6 address or a host with a port
      *[!0-9./]*) entry="$entry|*.$entry" ;; # a name, not an IPv4 address
    esac
    skip+=${skip:+|}$entry
  done
  export SEMAFFORE_PROXY_SKIP=$skip
  local https_name=HTTPS_PROXY http_name=HTTP_PROXY mask
  [ -n "${HTTPS_PROXY:-}" ] || https_name=https_proxy
  [ -n "${HTTP_PROXY:-}" ] || http_name=http_proxy
  # not a subshell, which would lose the exports of the entries
  mask=$(umask)
  umask 077
  {
    sed '/<\/settings>/d' provider_tests/maven-settings.xml
    echo '<proxies>'
    if [ -n "$https_proxy_url" ]; then
      proxy_entry https "$https_name"
    fi
    if [ -n "$http_proxy_url" ]; then
      proxy_entry http "$http_name"
    fi
    echo '</proxies>'
    echo '</settings>'
  } >"$work/maven-settings.xml"
  umask "$mask"
}

if have java && have mvn; then
  settings=${MAVEN_SETTINGS:-}
  if [ -z "$settings" ] && [ -n "$http_proxy_url$https_proxy_url" ]; then
    settings=$work/maven-settings.xml
    if [ -z "$dry" ]; then
      # not through a command substitution: the exports of the entries must stay
      maven_proxy_settings
    fi
  fi
  if [ -n "$ca_bundle" ]; then
    if [ -z "$dry" ]; then
      java_trust
    else
      export MAVEN_OPTS="${MAVEN_OPTS:-} -Djavax.net.ssl.trustStore=$work/truststore"
    fi
  fi
  (
    cd provider_tests/ofrep-java-tests
    maven() {
      run mvn -B -s "${settings:-../maven-settings.xml}" "$@"
    }
    # everything is downloaded first, by a test run that selects no test (no test has this tag): surefire resolves
    # what a run needs only when it starts one
    retry maven -q test -Dgroups=no-such-tag -DfailIfNoTests=false
    maven -o test
  )
fi

if have dotnet; then
  restore=(--locked-mode)
  if [ -n "${NUGET_CONFIG:-}" ]; then
    restore+=(--configfile "$NUGET_CONFIG")
  fi
  for suite in ofrep-dotnet-tests dotnet-integration-tests dotnet-inprocess-tests; do
    (
      cd "provider_tests/$suite"
      export DOTNET_CLI_TELEMETRY_OPTOUT=1
      retry run dotnet restore "${restore[@]}"
      run dotnet test --no-restore
    )
  done
fi
