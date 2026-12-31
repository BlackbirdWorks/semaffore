package relay_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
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

func TestFreePorts(t *testing.T) {
	t.Parallel()

	ports, err := relay.FreePorts(t.Context(), 8)

	require.NoError(t, err)
	require.Len(t, ports, 8)

	seen := map[int]bool{}
	for _, port := range ports {
		assert.Positive(t, port)
		assert.False(t, seen[port], "port %d is given twice", port)

		seen[port] = true
	}
}

func TestOutput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		args  []string
		want  string
		fails string
	}{
		{name: "standard output", args: []string{"env", "GOOS"}, want: runtime.GOOS},
		{name: "standard error of a failure", args: []string{"no-such-command"}, fails: "unknown command"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			got, err := relay.Output(t.Context(), "go", test.args...)

			if test.fails != "" {
				require.ErrorContains(t, err, test.fails)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, test.want, got)
		})
	}
}

func TestPoll(t *testing.T) {
	t.Parallel()

	ended, cancel := context.WithCancel(t.Context())
	cancel()

	tests := []struct {
		name  string
		ctx   context.Context
		limit time.Duration
		done  bool
		want  error
	}{
		{name: "done", ctx: t.Context(), limit: time.Hour, done: true},
		{name: "the context ended", ctx: ended, limit: time.Hour, want: context.Canceled},
		{name: "the limit passed", ctx: t.Context(), limit: time.Nanosecond, want: context.DeadlineExceeded},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			err := relay.Poll(test.ctx, test.limit, time.Millisecond, func(context.Context) bool { return test.done })

			require.ErrorIs(t, err, test.want)
		})
	}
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
