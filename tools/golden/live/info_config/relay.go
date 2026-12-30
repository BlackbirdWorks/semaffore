package main

import (
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"semaffore.invalid/golden/live/relay"
)

type runner struct {
	relay string
	work  string
}

// running is a started relay and its ops port.
type running struct {
	process *relay.Process
	client  *http.Client
	ops     string
}

func freePorts(ctx context.Context, count int) ([]int, error) {
	out := make([]int, count)

	for i := range out {
		port, err := relay.FreePort(ctx)
		if err != nil {
			return nil, err
		}

		out[i] = port
	}

	return out, nil
}

func write(root, name, text string) error {
	path := filepath.Join(root, name)

	return errors.Join(os.MkdirAll(filepath.Dir(path), 0o750), os.WriteFile(path, []byte(text), 0o600))
}

func setFile(name, encodedKey, flags string) (string, error) {
	key, err := base64.StdEncoding.DecodeString(encodedKey)

	return fmt.Sprintf("name: %s\napiKeys: [%s]\nflags:\n  - %s\n", name, key, flags), err
}

func listener(name string, port int, role string) string {
	return fmt.Sprintf("    - {name: %s, address: \"127.0.0.1:%d\"%s}\n", name, port, role)
}

// start runs the relay on the bootstrap file of dir; env nil gives it the environment of the recorder.
func (r runner) start(ctx context.Context, dir string, ops int, env []string) (running, error) {
	cmd := exec.CommandContext(ctx, r.relay, "--config", filepath.Join(dir, "bootstrap.yaml"))
	cmd.Env = env

	process, err := relay.Start(cmd, filepath.Join(dir, "relay.log"))

	return running{process: process, client: relay.Client(30 * time.Second), ops: strconv.Itoa(ops)}, err
}

// info is the answer of /info.
func (r running) info(ctx context.Context) (jsontext.Value, error) {
	status, body, err := relay.Do(ctx, r.client,
		relay.Request{Method: http.MethodGet, URL: "http://127.0.0.1:" + r.ops + "/info"})
	if err != nil {
		return nil, err
	}

	if status != http.StatusOK {
		return nil, fmt.Errorf("/info answered %d", status)
	}

	return body, nil
}

func (r running) config(ctx context.Context) (jsontext.Value, error) {
	body, err := r.info(ctx)
	if err != nil {
		return nil, err
	}

	config, ok := member(body, "config")
	if !ok {
		return nil, errors.New("/info has no config")
	}

	return config, nil
}

// until is the first value check accepts, polled: a guard against a hang, never a measure of the relay.
func (r running) until(what string, check func() (jsontext.Value, bool)) (jsontext.Value, error) {
	end := time.Now().Add(90 * time.Second)

	for time.Now().Before(end) {
		if found, ok := check(); ok {
			return found, nil
		}

		if r.process.Exited() {
			break
		}

		time.Sleep(50 * time.Millisecond)
	}

	return nil, fmt.Errorf("%s did not happen", what)
}
