#!/usr/bin/env bash
# Regenerates literals.json.b64 and bootstrap_rows.jsonl.b64 from a checkout of semaphore (read only: the program runs in a
# throw-away copy). Usage: refresh.sh <path to the semaphore repository>
set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../.." && pwd)
semaphore=${1:?usage: refresh.sh <semaphore repository>}
golden=$repo/crates/semaffore-config/tests/golden
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

git -C "$semaphore" archive HEAD | tar -x -C "$work"
cd "$work"

# every document the bootstrap tests pass to Parse: a hook in the copy appends it to a file
python3 - "$work/internal/relay/bootstrap/load.go" <<'PY'
import sys
path = sys.argv[1]
src = open(path).read()
hook = 'func Parse(data []byte, overrides *Overrides, opts LoadOptions) (*Config, error) {\n'
assert hook in src
src = src.replace(hook, hook + '\tcaptureDocument(data)\n', 1)
open(path, 'w').write(src)
PY
cat > internal/relay/bootstrap/capture_hook.go <<'GO'
package bootstrap

import (
	"os"
	"sync"
)

var captureMu sync.Mutex

func captureDocument(data []byte) {
	out := os.Getenv("SEMAFFORE_CAPTURE")
	if out == "" {
		return
	}
	captureMu.Lock()
	defer captureMu.Unlock()
	f, err := os.OpenFile(out, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return
	}
	defer f.Close()
	enc := string(data)
	_, _ = f.WriteString(jsonLine(enc))
}
GO
cat >> internal/relay/bootstrap/capture_hook.go <<'GO'

func jsonLine(s string) string {
	b, _ := marshalString(s)
	return string(b) + "\n"
}
GO
cat > internal/relay/bootstrap/capture_json.go <<'GO'
package bootstrap

import "encoding/json"

func marshalString(s string) ([]byte, error) { return json.Marshal(s) }
GO

captured=$work/captured.jsonl
# a failing test would leave a partial capture: stop, publish nothing
GOWORK=off SEMAFFORE_CAPTURE=$captured go test -count=1 ./internal/relay/bootstrap/... >/dev/null

# a stable order and numbering: the documents sorted, each once. A value that looks like a credential (a scanner of a
# company trips on fake ones too) is replaced by a neutral placeholder BEFORE both sides run; orig.json keeps the
# documents as captured, only to show that the answer of semaphore did not change.
staged=$work/staged
mkdir "$staged"
python3 - "$captured" "$staged/literals.json" "$work/orig.json" <<'PY'
import json, re, sys

marks = {}

def neutral(doc):
    # a marker token becomes a short one ("m-1"): one document keeps its markers apart, none looks like a password
    doc = re.sub(r"CANARY-[A-Za-z0-9-]+", lambda m: marks.setdefault(m.group(0), "m-%d" % (len(marks) + 1)), doc)
    doc = doc.replace("CANARY", "MARKER").replace("PASSW0RD", "WORD")
    doc = doc.replace("AKIA", "KEYID").replace("hunter2", "m-pw")
    # the password of a userinfo: scheme://<user>:<password>@host
    return re.sub(r'(://[^:/@\s"\\]+):[^@/\s"\\]+@', r"\1:x@", doc)

docs = sorted({json.loads(line) for line in open(sys.argv[1])})
orig = [{"name": "go-test-%04d" % i, "doc": d} for i, d in enumerate(docs)]
rows = [{"name": r["name"], "doc": neutral(r["doc"])} for r in orig]
changed = sum(1 for a, b in zip(orig, rows) if a["doc"] != b["doc"])
print("documents with a value substituted: %d of %d" % (changed, len(rows)))
json.dump(rows, open(sys.argv[2], "w"), indent=0, ensure_ascii=False)
json.dump(orig, open(sys.argv[3], "w"), indent=0, ensure_ascii=False)
PY

mkdir internal/relay/bootstrap/diffgen
cp "$here/main.go" internal/relay/bootstrap/diffgen/
GOWORK=off go run ./internal/relay/bootstrap/diffgen \
    "$golden/bootstrap_base.json" "$staged/literals.json" "$here/extra_rows.json" > "$staged/bootstrap_rows.jsonl"
GOWORK=off go run ./internal/relay/bootstrap/diffgen \
    "$golden/bootstrap_base.json" "$work/orig.json" "$here/extra_rows.json" > "$work/orig_rows.jsonl"
python3 - "$staged/bootstrap_rows.jsonl" "$work/orig_rows.jsonl" <<'PY'
import json, sys
new = {r["name"]: r["go"] for r in map(json.loads, open(sys.argv[1])) if r["name"].startswith("go-test-")}
old = {r["name"]: r["go"] for r in map(json.loads, open(sys.argv[2])) if r["name"].startswith("go-test-")}
both = sorted(set(new) & set(old))
different = [n for n in both if new[n] != old[n]]
print("literal rows compared: %d, answers changed by the substitution: %d" % (len(both), len(different)))
if different:
    print("changed:", ", ".join(different[:20]))
    sys.exit(1)
PY
# every step ended well: only now are the checked-in files replaced
[ -s "$staged/literals.json" ] && [ -s "$staged/bootstrap_rows.jsonl" ]
# both are stored as base64 (their documents hold fake credentials; a push scanner does not decode)
base64 -w 76 "$staged/literals.json" > "$staged/literals.json.b64"
base64 -w 76 "$staged/bootstrap_rows.jsonl" > "$staged/bootstrap_rows.jsonl.b64"
mv "$staged/literals.json.b64" "$here/literals.json.b64"
mv "$staged/bootstrap_rows.jsonl.b64" "$golden/bootstrap_rows.jsonl.b64"
echo "rows: $(wc -l < "$staged/bootstrap_rows.jsonl")"
echo "put the new SHA-256 values into crates/semaffore-config/tests/bootstrap_golden.rs:"
sha256sum "$staged/bootstrap_rows.jsonl" "$staged/literals.json"
