package relay_test

import (
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"semaffore.invalid/golden/live/relay"
)

func TestFreePort(t *testing.T) {
	t.Parallel()

	port, err := relay.FreePort(t.Context())

	require.NoError(t, err)
	assert.Positive(t, port)
}

func TestBootstrap(t *testing.T) {
	t.Parallel()

	got := relay.Bootstrap("files", 8080)

	assert.Contains(t, got, "path: files}")
	assert.Contains(t, got, `address: "127.0.0.1:8080"`)
}

func TestDo(t *testing.T) {
	t.Parallel()

	key := ""

	tests := []struct {
		name string
		key  *string
		want string
	}{
		{name: "no key header", want: "false"},
		{name: "empty key header", key: &key, want: "true"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, sent := r.Header["X-Api-Key"]
				w.WriteHeader(http.StatusAccepted)

				if sent {
					_, _ = w.Write([]byte("true"))

					return
				}

				_, _ = w.Write([]byte("false"))
			}))
			t.Cleanup(server.Close)

			status, body, err := relay.Do(t.Context(), relay.Client(time.Minute),
				relay.Request{Method: http.MethodPost, URL: server.URL, Body: "{}", Key: test.key})

			require.NoError(t, err)
			assert.Equal(t, http.StatusAccepted, status)
			assert.Equal(t, test.want, string(body))
		})
	}
}

func TestStart(t *testing.T) {
	t.Parallel()

	log := filepath.Join(t.TempDir(), "relay.log")

	process, err := relay.Start(exec.CommandContext(t.Context(), "go", "version"), log)
	require.NoError(t, err)

	assert.Eventually(t, process.Exited, time.Minute, 10*time.Millisecond)
	require.NoError(t, process.Stop(time.Minute))

	said, err := os.ReadFile(log)
	require.NoError(t, err)
	assert.Contains(t, string(said), "go version")
}
