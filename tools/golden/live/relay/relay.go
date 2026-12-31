// Package relay runs a built Go relay of semaphore and asks it, for the recorders of rows that only a running relay
// gives.
package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"time"
)

// ErrNotStopped is returned by Stop for a relay that had to be killed.
var ErrNotStopped = errors.New("the relay did not stop in time")

// errNoPort is returned for a listener whose address holds no TCP port.
var errNoPort = errors.New("the listener has no TCP port")

// FreePort is a port the system gives as free now, so that two runs on one machine do not clash.
func FreePort(ctx context.Context) (int, error) {
	ports, err := FreePorts(ctx, 1)
	if err != nil {
		return 0, err
	}

	return ports[0], nil
}

// FreePorts is count different ports that are free now: each is held until all are taken, so that none is given twice.
func FreePorts(ctx context.Context, count int) (ports []int, err error) {
	for range count {
		listener, listenErr := new(net.ListenConfig).Listen(ctx, "tcp", "127.0.0.1:0")
		if listenErr != nil {
			return nil, fmt.Errorf("find a free port: %w", listenErr)
		}

		defer func() { err = errors.Join(err, listener.Close()) }()

		address, ok := listener.Addr().(*net.TCPAddr)
		if !ok {
			return nil, errNoPort
		}

		ports = append(ports, address.Port)
	}

	return ports, nil
}

// Output runs the program name and returns what it wrote to standard output, without the space around it. The error of
// a program that failed holds what it wrote to standard error.
func Output(ctx context.Context, name string, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, name, args...).Output()

	var failed *exec.ExitError
	if errors.As(err, &failed) {
		return "", fmt.Errorf("%w: %s", err, bytes.TrimSpace(failed.Stderr))
	}

	if err != nil {
		return "", err
	}

	return strings.TrimSpace(string(out)), nil
}

// Poll calls done, and again after each every, until it reports true, limit has passed or ctx ends. It returns nil for
// the first, and the error of the context for the others.
func Poll(ctx context.Context, limit, every time.Duration, done func(context.Context) bool) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()

	tick := time.NewTicker(every)
	defer tick.Stop()

	for !done(ctx) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}

	return nil
}

// Bootstrap is a bootstrap file that serves the flag sets under flagsets/ of the directory files on the port api.
func Bootstrap(files string, api int) string {
	return fmt.Sprintf("version: 2\nconnections:\n  control: {type: file, path: %s}\nflagSets:\n  jitter: 0\n"+
		"  sources:\n    - {connection: control, prefix: flagsets/}\nserver:\n  listeners:\n"+
		"    - {name: api, address: \"127.0.0.1:%d\"}\n", files, api)
}

// Process is a started relay.
type Process struct {
	cmd  *exec.Cmd
	log  *os.File
	done chan struct{}
}

// Start runs cmd with its output appended to the file logPath. The caller ends it with Stop.
func Start(cmd *exec.Cmd, logPath string) (*Process, error) {
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open the relay log: %w", err)
	}

	cmd.Stdout, cmd.Stderr = log, log

	err = cmd.Start()
	if err != nil {
		return nil, errors.Join(fmt.Errorf("start the relay: %w", err), log.Close())
	}

	process := &Process{cmd: cmd, log: log, done: make(chan struct{})}

	go func() {
		defer close(process.done)

		// a relay stopped by a signal ends with an error that says nothing of the rows
		_ = cmd.Wait()
	}()

	return process, nil
}

// Exited reports whether the relay has ended.
func (p *Process) Exited() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

// Stop sends SIGTERM to the relay and waits for it, at most for timeout; then it is killed.
func (p *Process) Stop(timeout time.Duration) error {
	defer func() { _ = p.log.Close() }()

	err := p.cmd.Process.Signal(syscall.SIGTERM)
	if err != nil && !errors.Is(err, os.ErrProcessDone) {
		return fmt.Errorf("stop the relay: %w", err)
	}

	select {
	case <-p.done:
		return nil
	case <-time.After(timeout):
	}

	err = p.cmd.Process.Kill()
	<-p.done

	return errors.Join(ErrNotStopped, err)
}

// Client asks a relay and keeps no connection, so that nothing outlives a relay.
func Client(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:   timeout,
		Transport: &http.Transport{DisableKeepAlives: true, DisableCompression: true},
	}
}

// Request is one request to a relay. A nil Key sends no X-API-Key header.
type Request struct {
	Method string
	URL    string
	Body   string
	Key    *string
}

// Do sends request and reads the whole answer.
func Do(ctx context.Context, client *http.Client, request Request) (int, []byte, error) {
	var body io.Reader
	if request.Body != "" {
		body = strings.NewReader(request.Body)
	}

	out, err := http.NewRequestWithContext(ctx, request.Method, request.URL, body)
	if err != nil {
		return 0, nil, fmt.Errorf("build a request: %w", err)
	}

	out.Header.Set("Content-Type", "application/json")

	if request.Key != nil {
		out.Header.Set("X-API-Key", *request.Key)
	}

	answer, err := client.Do(out)
	if err != nil {
		return 0, nil, fmt.Errorf("ask the relay: %w", err)
	}

	data, err := io.ReadAll(answer.Body)

	err = errors.Join(err, answer.Body.Close())
	if err != nil {
		return 0, nil, fmt.Errorf("read the answer: %w", err)
	}

	return answer.StatusCode, data, nil
}
