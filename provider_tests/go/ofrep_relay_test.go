package integrationtests_test

import (
	"context"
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
	// the scenario files hold this placeholder where their public test key was; the store is served to it as it is
	ofrepKey          = "__SCENARIO_API_KEY__"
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

// writeOFREPStore writes a file store: the flag file, and the flag set file that serves it to the key ofrepKey, with
// the segments file when one is given.
func writeOFREPStore(t *testing.T, flagsYAML string, segmentsYAML ...string) string {
	t.Helper()

	dir := t.TempDir()

	put := func(key, content string) {
		require.NoError(t, os.MkdirAll(filepath.Join(dir, filepath.Dir(key)), ofrepDirMode))
		require.NoError(t, os.WriteFile(filepath.Join(dir, key), []byte(content), ofrepFileMode))
	}

	put("flags/integration.yaml", flagsYAML)
	set := "name: integration\napiKeys: [" + ofrepKey + "]\nflags:\n  - {key: flags/integration.yaml}\n"

	for _, segments := range segmentsYAML {
		put("segments/integration.yaml", segments)
		set += "segments:\n  - {key: segments/integration.yaml}\n"
	}

	put("flagsets/integration.yaml", set)

	return dir
}

// freePorts are two ports that nothing listens on, on loopback; one that another address holds makes the start
// fail, which is tried again. Both are held until both are known: a port given back before the next one is asked for
// can be handed out again.
func freePorts(t *testing.T) (int, int) {
	t.Helper()

	var ports [2]int

	for i := range ports {
		listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)

		defer func() { require.NoError(t, listener.Close()) }()

		addr, ok := listener.Addr().(*net.TCPAddr)
		require.True(t, ok)

		ports[i] = addr.Port
	}

	return ports[0], ports[1]
}

// startOFREPRelay starts the relay binary on a free loopback port, serving flagsYAML (and the segments file, when one
// is given), and returns its base URL.
func startOFREPRelay(t *testing.T, flagsYAML string, segmentsYAML ...string) string {
	t.Helper()

	store := writeOFREPStore(t, flagsYAML, segmentsYAML...)

	raw, err := os.ReadFile(filepath.Join("..", "bootstrap.yaml"))
	require.NoError(t, err)

	var lastErr error

	for range ofrepStartTries {
		port, opsPort := freePorts(t)

		cfg := strings.NewReplacer(
			`address: ":1031"`, fmt.Sprintf(`address: ":%d"`, port),
			`address: ":2031"`, fmt.Sprintf(`address: ":%d"`, opsPort),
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
	return strings.Contains(logged, `"address":"`+strings.TrimPrefix(baseURL, "http://127.0.0.1")+`"`) &&
		strings.Contains(logged, `"address":"`+strings.TrimPrefix(opsURL, "http://127.0.0.1")+`"`)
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
