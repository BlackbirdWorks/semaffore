package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"

	"semaffore.invalid/golden/live/relay"
)

const (
	valkeyImage = "docker.io/valkey/valkey@sha256:92ba8a0e8a8830667bf251bf1784f154bbe9ac3087d80d2c65463ac079f4397e"
	tenantSet   = "dGVuYW50LWtleQ=="
	segmentDocs = "apiVersion: semaphore/v1\nkind: Segments\nflavour: x\nsegments:\n" +
		"  - {name: snap, connection: v, mode: snapshot, key: \"semaphore:segment:{snap}\", " +
		"version: {key: \"semaphore:segment:snap:version\", interval: 1s}}\n" +
		"  - {name: always, connection: v, mode: snapshot, key: \"semaphore:segment:{always}\"}\n" +
		"  - {name: look, connection: v, mode: lookup, key: \"semaphore:segment:{look}\", " +
		"version: {key: \"semaphore:segment:look:version\", interval: 1s}}\n"
	publicSet = "name: s\npublic: true\nflags: [{key: f.yaml}]\nsegments: [{key: segs.yaml}]\n"
	dynamic   = "dynamicStates"
)

func segmentFlags() string {
	var out strings.Builder

	out.WriteString("f:\n  colour: blue\n  variations: {on: true, off: false}\n  targeting:\n")

	for _, name := range []string{"look", "snap", "always"} {
		out.WriteString("    - query: targetingKey in segment(\"" + name + "\")\n      variation: on\n")
	}

	out.WriteString("  defaultRule: {variation: off}\n")

	return out.String()
}

// part is the fields of segment_fields of valkey_usage.rs: those that want names, and the dynamic states of the first
// flag set. They keep the order of want.
func part(config, want jsontext.Value) (jsontext.Value, error) {
	var out bytes.Buffer

	in := jsontext.NewDecoder(bytes.NewReader(want))
	enc := jsontext.NewEncoder(&out)

	_, err := in.ReadToken()
	err = errors.Join(err, enc.WriteToken(jsontext.BeginObject))

	put := func(name string, value jsontext.Value, found bool) error {
		if !found {
			value = jsontext.Value("null")
		}

		return errors.Join(enc.WriteToken(jsontext.String(name)), enc.WriteValue(value))
	}

	for err == nil && in.PeekKind() != jsontext.KindEndObject {
		var name jsontext.Token

		name, err = in.ReadToken()
		if err != nil {
			break
		}

		key := name.String()
		err = in.SkipValue()

		if key != dynamic {
			value, found := member(config, key)
			err = errors.Join(err, put(key, value, found))
		}
	}

	var held struct {
		FlagSets []struct {
			Segments struct {
				DynamicStates jsontext.Value `json:"dynamicStates"`
			} `json:"segments"`
		} `json:"flagSets"`
	}

	err = errors.Join(err, json.Unmarshal(config, &held))

	var states jsontext.Value
	if len(held.FlagSets) > 0 {
		states = held.FlagSets[0].Segments.DynamicStates
	}

	err = errors.Join(err, put(dynamic, states, states != nil), enc.WriteToken(jsontext.EndObject))

	return bytes.TrimSpace(out.Bytes()), err
}

func equal(a, b jsontext.Value) bool {
	var left, right any

	return json.Unmarshal(a, &left) == nil && json.Unmarshal(b, &right) == nil && reflect.DeepEqual(left, right)
}

// collector takes the traces of the relay and drops them.
func collector(ctx context.Context) (string, func() error, error) {
	listen, err := new(net.ListenConfig).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, fmt.Errorf("listen for traces: %w", err)
	}

	server := &http.Server{
		ReadHeaderTimeout: time.Minute,
		Handler:           http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
	}
	served := make(chan error, 1)

	go func() { served <- server.Serve(listen) }()

	stop := func() error {
		err := server.Close()
		if serveErr := <-served; !errors.Is(serveErr, http.ErrServerClosed) {
			err = errors.Join(err, serveErr)
		}

		return err
	}

	return "http://" + listen.Addr().String(), stop, nil
}

func docker(ctx context.Context, args ...string) (string, error) {
	out, err := relay.Output(ctx, "docker", args...)
	if err != nil {
		return "", fmt.Errorf("docker %s: %w", args[0], err)
	}

	return out, nil
}

// fill waits for Valkey and writes the segments; broken makes the set of "snap" a string.
func fill(ctx context.Context, container string, broken bool) error {
	cli := func(args ...string) (string, error) {
		return docker(ctx, append([]string{"exec", container, "valkey-cli"}, args...)...)
	}

	err := relay.Poll(ctx, time.Minute, 50*time.Millisecond, func(context.Context) bool {
		pong, err := cli("ping")

		return err == nil && pong == "PONG"
	})
	if err != nil {
		return fmt.Errorf("the Valkey server did not start: %w", err)
	}

	snap := []string{"SADD", "semaphore:segment:{snap}", "a", "b", "c"}
	if broken {
		snap = []string{"SET", "semaphore:segment:{snap}", "text"}
	}

	for _, command := range [][]string{
		snap,
		{"SET", "semaphore:segment:snap:version", "1"},
		{"SADD", "semaphore:segment:{always}", "z"},
		{
			"HSET", "semaphore:segment:{always}:meta", "version", "4", "updatedAt", "2026-12-20T10:00:00.5+02:00",
			"members", "7", "layout", "set", "mode", "snapshot",
		},
	} {
		_, err := cli(command...)
		if err != nil {
			return err
		}
	}

	return nil
}

func prepareSegments(dir string, ports []int, traces string) error {
	files := filepath.Join(dir, "files")
	key, err := base64.StdEncoding.DecodeString(tenantSet)
	tenant := fmt.Sprintf("name: t\napiKeys: [%s]\nflags: [{key: f.yaml}]\nsegments: [{key: segs.yaml}]\n", key)
	address := func(port int) string {
		return `{type: valkey, addresses: ["127.0.0.1:` + strconv.Itoa(port) + `"]}`
	}
	bootstrap := fmt.Sprintf("version: 2\nconnections:\n  v: %s\n  spare: %s\n  gone: %s\n"+
		"  control: {type: file, path: %s}\nexporters:\n"+
		"  counts: {kind: valkey, eventType: usage, connection: v, flushInterval: 1h}\nflagSets:\n  jitter: 0\n"+
		"  sources:\n    - {connection: control, prefix: flagsets/}\nserver:\n  listeners:\n%s%s"+
		"observability:\n  tracing: {otlpEndpoint: \"%s\"}\ncacheDir: %s/cache\n",
		address(ports[0]), address(ports[0]), address(ports[3]), files, listener("api", ports[1], ""),
		listener("ops", ports[2], ", role: ops"), traces, files)

	return errors.Join(err, os.RemoveAll(dir),
		write(files, "f.yaml", segmentFlags()), write(files, "segs.yaml", segmentDocs),
		write(files, "flagsets/s.yaml", publicSet), write(files, "flagsets/t.yaml", tenant),
		write(dir, "bootstrap.yaml", bootstrap))
}

// answered polls until the relay says want, and keeps the last it said.
func (r running) answered(ctx context.Context, want jsontext.Value) (jsontext.Value, error) {
	var (
		last    jsontext.Value
		partErr error
	)

	// the limit is not a failure: what the relay said last is then recorded
	_ = relay.Poll(ctx, time.Minute, 100*time.Millisecond, func(ctx context.Context) bool {
		config, err := r.config(ctx)
		if err == nil {
			last, partErr = part(config, want)
		}

		return r.process.Exited() || partErr != nil || err == nil && equal(last, want)
	})

	if partErr != nil {
		return nil, partErr
	}

	// an interrupt also ends the relay, and Poll then returns nil: ask the context itself
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	if last == nil {
		return nil, errors.New("the relay did not answer /info")
	}

	return last, nil
}

// segments records a relay with segments, exporters and unknown fields over a Valkey server in Docker.
func (r runner) segments(ctx context.Context, docs recording, name, dirName string, broken bool) (err error) {
	dir := filepath.Join(r.work, dirName)

	want, err := docs.read(name)
	if err != nil {
		return err
	}

	// the Valkey port, the two of the relay, and one that nothing listens on
	ports, err := relay.FreePorts(ctx, 4)
	if err != nil {
		return err
	}

	traces, stopTraces, err := collector(ctx)
	if err != nil {
		return err
	}

	defer func() { err = errors.Join(err, stopTraces()) }()

	err = prepareSegments(dir, ports, traces)
	if err != nil {
		return fmt.Errorf("write the files: %w", err)
	}

	container := fmt.Sprintf("semaffore-golden-info-%d-%s", os.Getpid(), name)

	// registered before the start: an interrupt during it can leave a container behind
	defer func() {
		_, removeErr := docker(context.WithoutCancel(ctx), "rm", "-f", container)
		err = errors.Join(err, removeErr)
	}()

	_, err = docker(ctx, "run", "-d", "--rm", "--name", container, "-p",
		"127.0.0.1:"+strconv.Itoa(ports[0])+":6379", valkeyImage)
	if err != nil {
		return err
	}

	err = fill(ctx, container, broken)
	if err != nil {
		return err
	}

	started, err := r.start(ctx, dir, ports[2], nil)
	if err != nil {
		return err
	}

	defer func() { err = errors.Join(err, started.process.Stop(30*time.Second)) }()

	got, err := started.answered(ctx, want)
	if err != nil {
		return err
	}

	return docs.emit(name, got)
}
