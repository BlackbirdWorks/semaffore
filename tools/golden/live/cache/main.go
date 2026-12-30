// Command cache records the cache directories that a built Go relay of semaphore writes: cache-go and
// cache-go-sets/{two,removed,empty} of crates/semaffore/tests/fixtures (see the README of cache-go-sets).
//
//	go run ./cache <go-relay-binary> <work-dir> <fixtures-dir> <out-dir>
//
// A directory that differs from its recorded one only in what changes by run (the times and the generation of the
// manifest, and the etag and digest over them) is written as the recorded one, so that only a real difference shows.
package main

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"semaffore.invalid/golden/live/relay"
)

const (
	// test keys, base64
	keyA = "a2V5LWFhYQ=="
	keyB = "a2V5LWJiYg=="
)

type recorder struct{ relay, work, fixtures, out string }

func write(path, text string) error {
	return errors.Join(os.MkdirAll(filepath.Dir(path), 0o750), os.WriteFile(path, []byte(text), 0o600))
}

// saved polls until the cache of site holds a state of count objects.
func saved(process *relay.Process, site string, count int) error {
	for end := time.Now().Add(time.Minute); time.Now().Before(end) && !process.Exited(); {
		text, err := manifest(filepath.Join(site, "cache"))
		if err == nil && strings.Count(text, "\n  - name: ") == count {
			return nil
		}

		time.Sleep(50 * time.Millisecond)
	}

	return fmt.Errorf("no saved state of %d objects; see %s/relay.log", count, site)
}

// change is what happens to the files of a site after its first saved state.
type change struct {
	apply func() error
	after int
}

// run starts the relay on site, waits for a saved state of count objects, applies then and waits for what follows.
func (r recorder) run(ctx context.Context, site string, count int, then *change) (err error) {
	port, err := relay.FreePort(ctx)
	if err != nil {
		return err
	}

	bootstrap := fmt.Sprintf("version: 2\nconnections:\n  control: {type: file, path: %[1]s/files}\nflagSets:\n"+
		"  jitter: 0\n  pollInterval: 1s\n  sources:\n    - {connection: control, prefix: flagsets/}\n"+
		"cacheDir: %[1]s/cache\nserver:\n  listeners:\n    - {name: api, address: \"127.0.0.1:%[2]d\"}\n", site, port)

	err = write(filepath.Join(site, "bootstrap.yaml"), bootstrap)
	if err != nil {
		return err
	}

	cmd := exec.CommandContext(ctx, r.relay, "--config", filepath.Join(site, "bootstrap.yaml"))

	process, err := relay.Start(cmd, filepath.Join(site, "relay.log"))
	if err != nil {
		return err
	}

	defer func() { err = errors.Join(err, process.Stop(30*time.Second)) }()

	err = saved(process, site, count)
	if err != nil || then == nil {
		return err
	}

	err = then.apply()
	if err != nil {
		return err
	}

	return saved(process, site, then.after)
}

// one records cache-go: a flag file and a public flag set.
func (r recorder) one(ctx context.Context) error {
	site := filepath.Join(r.work, "one")

	err := errors.Join(
		write(filepath.Join(site, "files", "f.yaml"),
			"f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n"),
		write(filepath.Join(site, "files", "flagsets", "s.yaml"), "public: true\nflags:\n  - key: f.yaml\n"),
	)
	if err != nil {
		return err
	}

	err = r.run(ctx, site, 2, nil)
	if err != nil {
		return err
	}

	return emit(site, filepath.Join(r.fixtures, "cache-go"), filepath.Join(r.out, "cache-go"), false)
}

func remove(site string, names ...string) error {
	var failures []error
	for _, name := range names {
		failures = append(failures, os.Remove(filepath.Join(site, "files", "flagsets", name+".yaml")))
	}

	return errors.Join(failures...)
}

func prepare(site string) error {
	err := write(filepath.Join(site, "files", "f.yaml"), "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n")

	for _, set := range []struct{ name, key string }{{"a", keyA}, {"b", keyB}} {
		key, keyErr := base64.StdEncoding.DecodeString(set.key)
		err = errors.Join(err, keyErr, write(filepath.Join(site, "files", "flagsets", set.name+".yaml"),
			"apiKeys: ["+string(key)+"]\nflags:\n  - key: f.yaml\n"))
	}

	return err
}

// sets records one directory of cache-go-sets.
func (r recorder) sets(ctx context.Context, name string) error {
	site := filepath.Join(r.work, name)

	err := prepare(site)
	if err != nil {
		return err
	}

	// the objects of two sets and their flag file
	count := len([]string{"a", "b", "f"})

	switch name {
	case "two":
		err = r.run(ctx, site, count, nil)
	case "removed":
		err = r.run(ctx, site, count, &change{apply: func() error { return remove(site, "a") }, after: count - 1})
	default:
		err = r.run(ctx, site, count, nil)
		if err == nil {
			err = remove(site, "a", "b")
		}

		if err == nil {
			err = r.run(ctx, site, 0, nil)
		}
	}

	if err != nil {
		return err
	}

	return emit(site, filepath.Join(r.fixtures, "cache-go-sets", name),
		filepath.Join(r.out, "cache-go-sets", name), true)
}

func run(ctx context.Context, r recorder) error {
	err := r.one(ctx)
	if err != nil {
		return err
	}

	for _, name := range []string{"two", "removed", "empty"} {
		err = r.sets(ctx, name)
		if err != nil {
			return fmt.Errorf("set %s: %w", name, err)
		}
	}

	return nil
}

func main() {
	if len(os.Args) != 5 {
		fmt.Fprintln(os.Stderr, "usage: go run ./cache <go-relay-binary> <work-dir> <fixtures-dir> <out-dir>")
		os.Exit(2)
	}

	r := recorder{relay: os.Args[1], work: os.Args[2], fixtures: os.Args[3], out: os.Args[4]}

	// the work directory is emptied first
	err := os.RemoveAll(r.work)
	if err == nil {
		err = run(context.Background(), r)
	}

	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
