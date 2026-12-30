#!/usr/bin/env bash
# Self-test of the secret scan (.gitleaks.toml): plants every shape of secret the rules are meant to find, each in its
# own file, and requires a finding in THAT file. A second directory of placeholders and innocent code must give no
# finding at all. A last check requires every custom rule of the config to be hit by at least one planted shape, so a rule
# that is removed or stops matching cannot go unnoticed.
#
# Usage: secrets-selftest.sh <gitleaks binary> [config]   (config defaults to .gitleaks.toml)
#
# The samples are generated at run time in a temporary directory and assembled from pieces, so that this file matches
# no rule when it is scanned like any other file. The scan runs over the generated directories only, with the repository
# config and --max-decode-depth 0 exactly as the real gate does.
set -euo pipefail

bin=${1:?usage: secrets-selftest.sh <gitleaks binary> [config]}
cfg=${2:-.gitleaks.toml}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

q='"'
b='`'
pw="hunter""2x"        # a made-up password with a digit, in pieces
word="hunter""two"     # a made-up password of letters only
dotted="hunter.""Two"  # lower case, a dot, an upper case letter
uuid="0b3c1a52-9f1e-""4d5a-8f0e-2a6d7c1b9e44"
host="db.example.""com"
long="aB3dE5gH7jK9mN1pQ3sT5vX7zA9cD1fG3hJ5kL7"      # 40 mixed characters, in pieces
letters24="abcdefghijklmnopqrstuvwx"
dollar='$'

pos="$work/pos"
neg="$work/neg"
mkdir -p "$pos" "$neg"

put() { # put <dir> <file> <line...>: writes the lines, one per argument
	local dir=$1 file=$2
	shift 2
	mkdir -p "$dir/$(dirname "$file")"
	printf '%s\n' "$@" >"$dir/$file"
}

# Every shape has a directory of its own; the file inside has the extension the rule needs.
# 01-04: the first four shapes of the original set.
put "$pos" 01-token-go-test/x_test.go "package x" "const api""Token = ${q}${pw}${q}"
put "$pos" 02-url-docs/page.md "Connect with postgres://admin:${pw}@${host}/app"
put "$pos" 03-yaml/fixture.yaml "db:" "  pass""word: ${word}"
put "$pos" 04-pem/key.txt "-----BEGIN ""PRIVATE KEY-----" "x" "-----END ""PRIVATE KEY-----"
put "$pos" 05-aws-key-id/id.txt "id: AK""IAABCDEFGHIJKLMNOP"
put "$pos" 06-url-then-quote/a.go "package x" "var u = ${q}postgres://app:${pw}@${q} + host"
put "$pos" 07-name-suffix/b.go "package x" "const dynamoSecret""Key = ${q}${pw}${q}"
put "$pos" 08-dsn/c.go "package x" "var d = ${q}host=db user=app pass""word=${pw} dbname=app${q}"
put "$pos" 09-requirepass-arg/d.go "package x" "var a = []string{${q}--require""pass${q}, ${q}${pw}${q}}"
put "$pos" 10-acl/e.go "package x" "var l = ${q}user app on >${pw} ~* +@all${q}"
put "$pos" 11-raw-yaml/f.go "package x" "var y = ${b}" "db:" "  pass""word: ${pw}" "${b}"
# Unquoted values with a dot (the old allowlist passed them).
put "$pos" 12-dotted-yaml/g.yaml "db:" "  pass""word: ${dotted}"
put "$pos" 13-dotted-shell/h.sh "export POSTGRES_PASS""WORD=${dotted}"
put "$pos" 14-dotted-dsn/i.go "package x" "var d = ${q}host=db pass""word=${dotted} dbname=app${q}"
put "$pos" 15-dotted-requirepass/j.sh "redis-server --require""pass ${dotted}"
put "$pos" 16-dotted-acl/k.go "package x" "var l = ${q}user app on >${dotted} ~* +@all${q}"
# Names the old allowlist skipped, with a human-style password.
put "$pos" 17-key-password/l.go "package x" "const key""Password = ${q}${pw}${q}"
put "$pos" 18-password-header/m.go "package x" "const pass""wordHeader = ${q}${pw}${q}"
put "$pos" 19-password-env/n.go "package x" "const dbPass""wordEnv = ${q}${pw}${q}"
put "$pos" 20-password-redacted/o.go "package x" "const pass""wordRedacted = ${q}${pw}${q}"
put "$pos" 21-strong-word/p.go "package x" "const db""Password = ${q}${word}${q}"
# A secret in a workflow and in a CI script (the old allowlist skipped all of .github/).
put "$pos" 22-workflow-env/.github/workflows/w.yml "jobs:" "  j:" "    env:" "      API_TO""KEN: ${pw}${pw}${pw}"
put "$pos" 23-workflow-quoted/.github/workflows/w.yml "jobs:" "  j:" "    env:" "      DB_PASS""WORD: ${q}${word}${q}"
put "$pos" 24-ci-script/.github/ci-scripts/s.sh "export API_TO""KEN=${pw}${pw}${pw}"
# UUID API keys: scalar, block list, flow list, quoted list, Go slice, bare name "key" outside request fixtures.
put "$pos" 25-uuid-scalar/q.yaml "api""Key: ${uuid}"
put "$pos" 26-uuid-block-list/r.yaml "api""Keys:" "  - ${uuid}"
put "$pos" 27-uuid-flow-list/s.yaml "api""Keys: [${uuid}]"
put "$pos" 28-uuid-quoted-list/t.json "{${q}api""Keys${q}: [${q}${uuid}${q}]}"
put "$pos" 29-uuid-go-slice/u.go "package x" "var c = Config{API""Keys: []string{${q}${uuid}${q}}}"
put "$pos" 30-uuid-bare-key/v.json "{${q}key${q}: ${q}${uuid}${q}}"
put "$pos" 31-uuid-admin-list/w.yaml "auth:" "  admin""Keys:" "    - ${q}${uuid}${q}"
# Other shapes.
put "$pos" 32-query-token/x.md "curl https://h.example/p?tok""en=${pw}${pw}"
put "$pos" 33-bearer/y.go "package x" "var h = ${q}Bearer ${pw}${pw}${q}"
put "$pos" 34-newsecret/z.go "package x" "var s = connection.NewSec""ret(${q}${word}${q})"
put "$pos" 35-env-setter-generic/a1_test.go "package x" "func f(t T) { t.Setenv(${q}AWS_SECRET_ACCESS_""KEY${q}, ${q}${pw}${q}) }"
put "$pos" 38-env-setter-strong/a2_test.go "package x" "func f(t T) { t.Setenv(${q}DB_PASS""WORD${q}, ${q}${word}${q}) }"
put "$pos" 39-auth-header/a3.md "Authorization: Bear""er ${pw}${pw}"
put "$pos" 40-aws-key-short/a4.txt "id: AK""IAXYZ1234"
put "$pos" 42-name-value-pair/.github/workflows/w.yml "      - name: x" "        env:" "          - name: API_TO""KEN" "            value: ${pw}${pw}${pw}"
put "$pos" 41-query-strong/a5.md "curl https://h.example/p?si""g=${word}"
put "$pos" 36-github-token/b1.txt "tok: gh""p_abcdefghijklmnop"
put "$pos" 37-requirepass-line/c1.conf "require""pass ${dotted}"
# Marker spellings that only look like the allowed markers: the allowlist takes whole, exact values.
put "$pos" 43-marker-prefix-xxx/a6.yaml "pass""word: XXX_${pw}${pw}${pw}${pw}"
put "$pos" 44-marker-lower-string/a7.yaml "pass""word: string"
put "$pos" 45-marker-case-changeme/a8.yaml "pass""word: Change-Me"
put "$pos" 46-marker-lower-xxx/a9.yaml "pass""word: xxx_abcdef"
# Token- and key-named values that only look like a URL, a path or a word.
put "$pos" 47-url-secret-path/b2.yaml "api""Key: https://hooks.example/services/T0/B0/${long}"
put "$pos" 48-path-secret/b3.go "package x" "const api""Token = ${q}/${long}${q}"
put "$pos" 49-letters-run/b4.yaml "to""ken: ${letters24}"
put "$pos" 50-hyphen-passphrase/b5.go "package x" "const api""Token = ${q}correct-horse-battery${q}"

# Placeholder, empty, call, environment, field-access and name-only forms: none of these may be found.
put "$neg" n01.md "postgres://user:<pass""word>@${host}/app" "redis://:\${REDIS_PASS""WORD}@${host}:6379" \
	"Set pass""word to your own value before you start the server."
put "$neg" n02.yaml "pass""word: <pass""word>" "token: \${API_TO""KEN}" "api""Key: <your-api-key>" "secret: change-me" \
	"api""Keys: [<your-api-key>]" "api""Keys:" "  - <your-api-key>" "pass""word: \$DB_PASS""WORD"
put "$neg" n03.go "package x" \
	"const dynamoSecret""Key = testsecret.Decode(${q}${q})" \
	"const apiTo""kenOne = ${q}${q}" \
	"var u = ${q}postgres://app:${q} + cfg.Pass""word + ${q}@${q} + host" \
	"var a = []string{${q}--require""pass${q}, testsecret.Decode(x)}" \
	"var b = []string{${q}--require""pass${q}, cfg.Pass""word}" \
	"var c = []string{${q}--require""pass${q}, os.Getenv(${q}X${q})}" \
	"var d = ${q}host=db pass""word=\${PW} dbname=app${q}" \
	"var e = ${q}user app on >""change-me ~* +@all${q}" \
	"var f = ${q}user app on >${q} + testsecret.Decode(x) + ${q} ~*${q}" \
	"var g = ${q}Authorization: Bearer <to""ken>${q}" \
	"var h = Config{Pass""word: cfg.Pass""word, Token: tok}" \
	"var i = connection.NewSec""ret(testsecret.Decode(x))" \
	"type T struct{ Pass""word string }" \
	"func f() { pass""word := cfg.Pass""word; token, err := next(); _, _ = pass""word, token }" \
	"var j = Config{Sec""ret: os.Getenv(${q}X${q})}" \
	"const token""URL = ${q}https://example.com/token${q}" \
	"const secret""Name = ${q}secret${q}" \
	"const token""Path = ${q}/v1/token${q}" \
	"const token""Host = ${q}https://example.com/a/b${q}" \
	"const token""Type = ${q}Bearer${q}" \
	"const keyToken""File = ${q}tokenFile${q}" \
	"const glToken""Header = ${q}PRIVATE-TOKEN${q}" \
	"const api""KeyField = ${q}apiKey${q}" \
	"const private""KeyPEM = ${q}tls.key${q}" \
	"var k = map[string]string{${q}tok""en${q}: ${q}first${q}}" \
	"var l = ${q}{${q}targetingKey${q}: ${q}${uuid}${q}}${q}" \
	"var m = EvalContext{userKey: ${q}${uuid}${q}}" \
	"const headerAPIKey = ${q}X-Api-Key${q}"
put "$neg" n04.sh "export PG""PASSWORD=${dollar}PG_PASS" "redis-server --require""pass \${REDIS_PASS""WORD}" "curl -H 'Authorization: Bearer <to""ken>' ${host}"
put "$neg" n05/.github/workflows/w.yml "permissions:" "  id-""token: write" "  contents: read" "jobs:" "  j:" "    env:" \
	"      API_TO""KEN: \${{ secrets.API_TO""KEN }}" "      DB_PASS""WORD: \"\${{ secrets.DB_PASS""WORD }}\"" "      GOOS: linux"
put "$neg" n07.yaml "env:" "  - name: API_TO""KEN" "    value: \${{ secrets.API_TO""KEN }}" "  - name: GOOS" "    value: linux" "  - name: DB_PASS""WORD" "    value: <pass""word>"
put "$neg" n06.json "{${q}targetingKey${q}: ${q}${uuid}${q}, ${q}userKey${q}: ${q}${uuid}${q}}"

report="$work/report.json"
"$bin" dir "$pos" --config "$cfg" --max-decode-depth 0 --no-banner --no-color --redact -l error -r "$report" -f json >/dev/null 2>&1 || true
negreport="$work/neg.json"
"$bin" dir "$neg" --config "$cfg" --max-decode-depth 0 --no-banner --no-color --redact -l error -r "$negreport" -f json >/dev/null 2>&1 || true

fail=0
for d in "$pos"/*/; do
	shape=$(basename "$d")
	n=$(jq --arg s "/$shape/" '[.[] | select(.File | contains($s))] | length' "$report")
	if [ "$n" -ge 1 ]; then
		echo "ok   $shape: $n finding(s)"
	else
		echo "FAIL $shape: no finding, the rules miss this shape" >&2
		fail=1
	fi
done

# Every custom rule of the config must be hit by a planted shape.
for id in $(grep -E '^id = "generic-' "$cfg" | sed -E 's/^id = "([^"]+)"/\1/'); do
	n=$(jq --arg r "$id" '[.[] | select(.RuleID == $r)] | length' "$report")
	if [ "$n" -ge 1 ]; then
		echo "ok   rule $id: hit by a planted shape"
	else
		echo "FAIL rule $id: no planted shape reaches it" >&2
		fail=1
	fi
done

m=$(jq 'length' "$negreport")
if [ "$m" -eq 0 ]; then
	echo "ok   placeholder and innocent forms: 0 findings"
else
	echo "FAIL placeholder and innocent forms: $m finding(s), the rules flag them:" >&2
	jq -r '.[] | "  " + .File + ":" + (.StartLine|tostring) + " " + .RuleID' "$negreport" >&2
	fail=1
fi

# go.sum is skipped by gitleaks for every rule; the shape check must accept hash lines and refuse any other line.
gosum_check() {
	if command -v toolkit >/dev/null 2>&1; then
		toolkit check gosum "$1"
	else
		go run github.com/blackbirdworks/toolkit/cmd/toolkit@v0.2.4 check gosum "$1"
	fi
}
mkdir -p "$work/gosum-ok" "$work/gosum-bad"
printf '%s\n' "golang.org/x/text v0.3.0 h1:g61tztE5qeGQ89tm6NTjjM9VPIm088od1l6aSorWRWg=" \
	"golang.org/x/text v0.3.0/go.mod h1:NqM8EUOU14njkJ3fqMW+pc6Ldnwhi/IjpwHt7yyuwOQ=" >"$work/gosum-ok/go.sum"
printf '%s\n' "golang.org/x/text v0.3.0 h1:g61tztE5qeGQ89tm6NTjjM9VPIm088od1l6aSorWRWg=" \
	"pass""word = ${q}${pw}${pw}${q}" >"$work/gosum-bad/go.sum"
if gosum_check "$work/gosum-ok" >/dev/null 2>&1; then
	echo "ok   go.sum shape check: hash lines accepted"
else
	echo "FAIL go.sum shape check: refuses real go.sum lines" >&2
	fail=1
fi
if gosum_check "$work/gosum-bad" >/dev/null 2>&1; then
	echo "FAIL go.sum shape check: accepts a line that is not a hash line" >&2
	fail=1
else
	echo "ok   go.sum shape check: refuses a line that is not a hash line"
fi

exit "$fail"
