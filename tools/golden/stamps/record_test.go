// Records the stamp semaphore writes for each of the dates of crates/semaffore-core/tests/fixtures/golden/stamps.jsonl,
// one {"name","seconds","nanos","want"} object a line. It is copied into semaphore's `internal/relay/flagruntime`,
// to build a `FlagSet` from its flags (`golden.yaml`). It asks through `FlagSet.Stamp`, so that it builds against every
// semaphore commit recorded at, wherever the function that writes the date lives.
package flagruntime

import (
	"bufio"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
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

		date := time.Unix(row.Seconds, row.Nanos).UTC()
		step := flagdef.ScheduledStep{Date: &flagspec.UTCTime{Time: date}}
		set := &FlagSet{Flags: map[string]*flagdef.InternalFlag{
			"dated": {Scheduled: &[]flagdef.ScheduledStep{step}},
		}}
		row.Want = set.Stamp(date)
		require.NoError(t, enc.Encode(row))
	}

	require.NoError(t, os.WriteFile(os.Getenv("ROWS"), []byte(out.String()), 0o600))
}
