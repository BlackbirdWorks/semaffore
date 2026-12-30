package scenarios_test

import (
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"semaffore.invalid/golden/live/scenarios"
)

func write(t *testing.T, path, text string) {
	t.Helper()

	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte(text), 0o600))
}

func TestCopy(t *testing.T) {
	t.Parallel()

	key, err := base64.StdEncoding.DecodeString("YXV0aG9yaXplZF90b2tlbg==")
	require.NoError(t, err)

	tests := []struct {
		name string
		text string
		want string
	}{
		{name: "no key", text: "a: b\n", want: "a: b\n"},
		{name: "every key", text: string(key) + " " + string(key), want: "__SCENARIO_API_KEY__ __SCENARIO_API_KEY__"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			suites, target := t.TempDir(), t.TempDir()
			for _, file := range scenarios.Files() {
				write(t, filepath.Join(suites, file.From), test.text)
			}

			require.NoError(t, scenarios.Copy(suites, target, "abc"))

			got, err := os.ReadFile(filepath.Join(target, "ofrep-document/pin.json"))
			require.NoError(t, err)
			assert.Equal(t, test.want, string(got))

			listed, err := os.ReadFile(filepath.Join(target, "SOURCE.json"))
			require.NoError(t, err)
			assert.Contains(t, string(listed), "\"commit\": \"abc\",\n")
			assert.Contains(t, string(listed),
				fmt.Sprintf("\"ofrep-document/pin.json\": \"%x\"\n  }\n}\n", sha256.Sum256([]byte(test.want))))
		})
	}
}

func TestCopyMissingFile(t *testing.T) {
	t.Parallel()

	require.ErrorIs(t, scenarios.Copy(t.TempDir(), t.TempDir(), "abc"), os.ErrNotExist)
}
