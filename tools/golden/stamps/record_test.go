// Records what semaphore's `stampOf` writes for the dates of crates/semaffore-core/tests/fixtures/golden/stamps.jsonl,
// one {"name","seconds","nanos","want"} object a line. It is copied into semaphore's `internal/relay/flagruntime`,
// since the function is not exported (`golden.yaml`).
package flagruntime

import (
	"bufio"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type stampRow struct {
	Name    string `json:"name"`
	Seconds int64  `json:"seconds"`
	Nanos   int64  `json:"nanos"`
	Want    string `json:"want"`
}

func TestRecordStamps(t *testing.T) {
	t.Parallel()

	in, err := os.Open(os.Getenv("DATES"))
	require.NoError(t, err)

	defer in.Close()

	var out strings.Builder

	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)

	for lines := bufio.NewScanner(in); lines.Scan(); {
		var row stampRow

		require.NoError(t, json.Unmarshal(lines.Bytes(), &row))

		row.Want = stampOf(time.Unix(row.Seconds, row.Nanos))
		require.NoError(t, enc.Encode(row))
	}

	require.NoError(t, os.WriteFile(os.Getenv("ROWS"), []byte(out.String()), 0o600))
}
