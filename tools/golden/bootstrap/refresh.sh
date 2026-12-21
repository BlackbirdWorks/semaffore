#!/usr/bin/env bash
# Regenerates literals.json and bootstrap_rows.jsonl from a checkout of semaphore (read only: the program runs in a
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
GOWORK=off SEMAFFORE_CAPTURE=$captured go test -count=1 ./internal/relay/bootstrap/... >/dev/null || true

# a stable order and numbering: the documents sorted, each once
python3 - "$captured" "$here/literals.json" <<'PY'
import json, sys
docs = sorted({json.loads(line) for line in open(sys.argv[1])})
rows = [{"name": "go-test-%04d" % i, "doc": d} for i, d in enumerate(docs)]
json.dump(rows, open(sys.argv[2], "w"), indent=0, ensure_ascii=False)
PY

mkdir internal/relay/bootstrap/diffgen
cp "$here/main.go" internal/relay/bootstrap/diffgen/
echo '[]' > "$work/extra.json"
GOWORK=off go run ./internal/relay/bootstrap/diffgen \
    "$golden/bootstrap_base.json" "$here/literals.json" "$work/extra.json" > "$golden/bootstrap_rows.jsonl"
echo "rows: $(wc -l < "$golden/bootstrap_rows.jsonl")"
