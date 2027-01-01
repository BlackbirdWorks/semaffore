// Records what semaphore's readers take from the documents of crates/semaffore-config/tests/fixtures/golden/aliases.jsonl,
// one {"name","reader","input","want"} object a line. The want of a read set file is the list of its API keys, so that no keys
// and one empty key differ; any other want is a string. A refused document has a want that starts with "refused", with the
// message for a set file. It is copied into semaphore's
// `internal/relay/flagsource`, since the readers are internal (`golden.yaml`).
package flagsource_test

import (
	"bufio"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

type aliasRow struct {
	Name   string `json:"name"`
	Reader string `json:"reader"`
	Input  string `json:"input"`
	Want   any    `json:"want"`
}

// lookup gives the one variable that the documents name.
func lookup(name string) (string, bool) {
	if name != "U" {
		return "", false
	}

	return "http://localhost", true
}

func read(t *testing.T, reader, input string) any {
	t.Helper()

	if reader == "api_keys" {
		file, err := flagsource.DecodeSetFile([]byte(input))
		if err != nil {
			return "refused: " + err.Error()
		}

		// A list in every case: a nil slice would be written as null.
		return append([]string{}, file.APIKeys...)
	}

	require.Contains(t, []string{"enrichment", "bootstrap"}, reader)

	cfg, err := bootstrap.Parse([]byte(input), nil, bootstrap.LoadOptions{LookupEnv: lookup})
	if err != nil {
		return "refused"
	}

	if reader == "bootstrap" {
		return "read"
	}

	entries := make([]string, 0, len(cfg.Evaluation.ContextEnrichment))
	for _, key := range slices.Sorted(maps.Keys(cfg.Evaluation.ContextEnrichment)) {
		entries = append(entries, fmt.Sprintf("%s=%v", key, cfg.Evaluation.ContextEnrichment[key]))
	}

	return strings.Join(entries, " ")
}

func TestRecordAliases(t *testing.T) {
	t.Parallel()

	in, err := os.Open(os.Getenv("DOCUMENTS"))
	require.NoError(t, err)

	defer in.Close()

	var out strings.Builder

	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)

	for lines := bufio.NewScanner(in); lines.Scan(); {
		var row aliasRow

		require.NoError(t, json.Unmarshal(lines.Bytes(), &row))

		row.Want = read(t, row.Reader, row.Input)
		require.NoError(t, enc.Encode(row))
	}

	require.NoError(t, os.WriteFile(os.Getenv("ROWS"), []byte(out.String()), 0o600))
}
