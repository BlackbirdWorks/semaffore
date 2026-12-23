package integrationtests_test

import (
	"context"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// the public test key of the scenario files, which hold a placeholder in its place
	ofrepPublicB64    = "YXV0aG9yaXplZF90b2tlbg=="
	ofrepReadyTimeout = 20 * time.Second
	ofrepReadyTick    = 50 * time.Millisecond
	ofrepStopTimeout  = 10 * time.Second
	ofrepStartTries   = 3
	ofrepDirMode      = 0o750
	ofrepFileMode     = 0o600
	// what the relay logs when a listener cannot bind because the port is in use
	ofrepPortTaken = "Address already in use"
)

type ofrepRelayExitError struct{ output string }

// ofrepLog is the output of the relay process: written by the process copy goroutines, read by the test.
type ofrepLog struct {
	text strings.Builder
	mu   sync.Mutex
}

// ofrepKey is the API key the store serves the flags to.
func ofrepKey(t *testing.T) string {
	t.Helper()

	key, err := base64.StdEncoding.DecodeString(ofrepPublicB64)
	require.NoError(t, err)

	return string(key)
}

// ofrepRelayBinary is the relay the suite starts: RELAY_BIN, else the debug binary of this repository.
func ofrepRelayBinary(t *testing.T) string {
	t.Helper()

	if bin := os.Getenv("RELAY_BIN"); bin != "" {
		return bin
	}

	bin, err := filepath.Abs(filepath.Join("..", "..", "target", "debug", "semaffore"))
	require.NoError(t, err)

	return bin
}

// writeOFREPStore writes a file store: the flag file, and the flag set file that serves it to the key ofrepAPIKey.
func writeOFREPStore(t *testing.T, flagsYAML string) string {
	t.Helper()

	dir := t.TempDir()

	put := func(key, content string) {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, filepath.Dir(key)), ofrepDirMode))
		require.NoError(t, os.WriteFile(filepath.Join(dir, key), []byte(content), ofrepFileMode))
	}

	put("flags/integration.yaml", flagsYAML)
	put("flagsets/integration.yaml",
		"name: integration\napiKeys: ["+ofrepKey(t)+"]\nflags:\n  - {key: flags/integration.yaml}\n")

	return dir
}

// freeLoopbackPort is a loopback port that nothing listens on.
func freeLoopbackPort(t *testing.T) int {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)
	require.NoError(t, listener.Close())

	return addr.Port
}

// startOFREPRelay starts the relay binary on a free loopback port, serving flagsYAML, and returns its base URL.
func startOFREPRelay(t *testing.T, flagsYAML string) string {
	t.Helper()

	store := writeOFREPStore(t, flagsYAML)

	raw, err := os.ReadFile(filepath.Join("..", "bootstrap.yaml"))
	require.NoError(t, err)

	var lastErr error

	for range ofrepStartTries {
		port, opsPort := freeLoopbackPort(t), freeLoopbackPort(t)

		// the copied file has the `:port` form, which this relay does not listen on yet
		cfg := strings.NewReplacer(
			`address: ":1031"`, fmt.Sprintf(`address: "127.0.0.1:%d"`, port),
			`address: ":2031"`, fmt.Sprintf(`address: "127.0.0.1:%d"`, opsPort),
			"path: ./openfeature/provider_tests/store", "path: "+store,
			"pollInterval: 1s", "pollInterval: 1h",
		).Replace(string(raw))
		cfgPath := filepath.Join(t.TempDir(), "bootstrap.yaml")
		require.NoError(t, os.WriteFile(cfgPath, []byte(cfg), ofrepFileMode))

		baseURL := fmt.Sprintf("http://127.0.0.1:%d", port)

		lastErr = runOFREPRelay(t, cfgPath, baseURL, fmt.Sprintf("http://127.0.0.1:%d", opsPort))
		if lastErr == nil {
			return baseURL
		}

		// only a port taken between the probe and the bind is worth another start
		if !strings.Contains(lastErr.Error(), ofrepPortTaken) {
			break
		}
	}

	require.NoError(t, lastErr)

	return ""
}

// ofrepRelayEnv is the environment of the relay: that of the test without the variables that would override the
// bootstrap file or export traces, and the file.
func ofrepRelayEnv(cfgPath string) []string {
	env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
		return strings.HasPrefix(entry, "SEMAPHORE_") || strings.HasPrefix(entry, "OTEL_")
	})

	return append(env, "SEMAPHORE_CONFIG="+cfgPath)
}

// runOFREPRelay starts the process and waits for /readyz, which the ops listener at opsURL serves; it stops the process
// with the test. It returns an error when the process exits first.
func runOFREPRelay(t *testing.T, cfgPath, baseURL, opsURL string) error {
	t.Helper()

	var output ofrepLog

	// the relay has no command line: the variable names the file, as semaphore reads it too
	cmd := exec.CommandContext(context.WithoutCancel(t.Context()), ofrepRelayBinary(t))
	cmd.Env = ofrepRelayEnv(cfgPath)
	cmd.Stdout = &output
	cmd.Stderr = &output
	require.NoError(t, cmd.Start())

	exited := make(chan struct{})

	go func() {
		_ = cmd.Wait()

		close(exited)
	}()

	t.Cleanup(func() {
		_ = cmd.Process.Signal(syscall.SIGTERM)

		select {
		case <-exited:
		case <-time.After(ofrepStopTimeout):
			_ = cmd.Process.Kill()

			<-exited

			assert.Fail(t, "the relay did not exit after SIGTERM and was killed", output.String())
		}
	})

	client := &http.Client{Timeout: ofrepReadyTimeout}
	deadline := time.NewTimer(ofrepReadyTimeout)

	defer deadline.Stop()

	for {
		select {
		case <-exited:
			return fmt.Errorf("relay exited before it was ready: %w", ofrepRelayExitError{output: output.String()})
		case <-deadline.C:
			require.FailNow(t, "relay not ready", "%s", output.String())
		case <-time.After(ofrepReadyTick):
			// /readyz answers for this process only once it logged the addresses it listens on (another process may
			// hold a port this one failed to bind), and it is still running
			if !ofrepListening(output.String(), baseURL, opsURL) || !ofrepReady(t, client, opsURL) {
				continue
			}

			select {
			case <-exited:
				return fmt.Errorf("relay exited before it was ready: %w", ofrepRelayExitError{output: output.String()})
			default:
				return nil
			}
		}
	}
}

// ofrepListening tells that the log of the process holds the addresses of both listeners: /readyz answers for this
// process only once it logged them (another process may hold a port this one failed to bind).
func ofrepListening(logged, baseURL, opsURL string) bool {
	return strings.Contains(logged, `"address":"`+strings.TrimPrefix(baseURL, "http://")+`"`) &&
		strings.Contains(logged, `"address":"`+strings.TrimPrefix(opsURL, "http://")+`"`)
}

// ofrepReady asks /readyz of the ops listener and tells whether it answered 200.
func ofrepReady(t *testing.T, client *http.Client, opsURL string) bool {
	t.Helper()

	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, opsURL+"/readyz", http.NoBody)
	require.NoError(t, err)

	resp, err := client.Do(req)
	if err != nil {
		return false
	}

	_ = resp.Body.Close()

	return resp.StatusCode == http.StatusOK
}

func (e ofrepRelayExitError) Error() string { return e.output }

func (l *ofrepLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	got, err := l.text.Write(p)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (l *ofrepLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.text.String()
}
