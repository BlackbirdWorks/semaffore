// Command info_config records the config object of GET /info of a built Go relay of semaphore, one file per state.
//
//	go run ./info_config <go-relay-binary> <work-dir> <recorded-dir> <out-dir>
//
// The states and the files are those of crates/semaffore/tests/describe/info_config.rs, and for segments and segments_broken
// those of info_tells_of_segments_exporters_and_unknown_fields_as_semaphore_does in valkey_usage.rs; these two need
// Docker for a Valkey server. It also writes the openTelemetry object for the rows of info_otel.rs (info_otel_*.json,
// which lie in the folder above the recorded one). An answer that differs from its recorded file only in what changes by
// run (times, pass counts, and the start-up counts of settle) is written as the recorded file, so that only a real
// difference shows.
package main

import (
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"semaffore.invalid/golden/live/relay"
)

// otelState is a state of info_otel.rs: the tracing section and the environment.
type otelState struct {
	name    string
	tracing string
	env     []string
}

func otelStates() ([]otelState, error) {
	// a credential-looking value of the endpoint, base64 (the test builds the same)
	marker, err := base64.StdEncoding.DecodeString("Y29sbGVjdG9yLXRva2Vu")

	return []otelState{
		{
			"info_otel_bootstrap",
			`{otlpEndpoint: "http://127.0.0.1:1/x?token=` + string(marker) +
				`", serviceName: svc, sampler: traceidratio}`,
			[]string{"OTEL_TRACES_SAMPLER_ARG=0.5"},
		},
		{
			"info_otel_environment", "{}",
			[]string{"OTEL_EXPORTER_OTLP_ENDPOINT=http://127.0.0.1:1", "OTEL_SERVICE_NAME=envsvc"},
		},
		{"info_otel_off", "{}", nil},
	}, err
}

// otel records openTelemetry of GET /info.
func (r runner) otel(ctx context.Context, docs recording, state otelState) (err error) {
	dir := filepath.Join(r.work, state.name)

	ports, err := relay.FreePorts(ctx, 2)
	if err != nil {
		return err
	}

	bootstrap := fmt.Sprintf("version: 2\nconnections:\n  c: {type: file, path: %s/files}\nflagSets:\n"+
		"  sources: [{connection: c, prefix: f/}]\nserver:\n  listeners:\n%s%sobservability:\n  tracing: %s\n",
		dir, listener("api", ports[0], ""), listener("ops", ports[1], ", role: ops"), state.tracing)

	err = errors.Join(os.RemoveAll(dir), os.MkdirAll(filepath.Join(dir, "files", "f"), 0o750),
		write(dir, "bootstrap.yaml", bootstrap))
	if err != nil {
		return err
	}

	env := slices.DeleteFunc(os.Environ(), func(entry string) bool { return strings.HasPrefix(entry, "OTEL_") })

	started, err := r.start(ctx, dir, ports[1], append(env, state.env...))
	if err != nil {
		return err
	}

	var got jsontext.Value

	defer func() {
		err = errors.Join(err, started.process.Stop(time.Minute))
		if err == nil {
			err = docs.emit(state.name, got)
		}
	}()

	info, err := started.until("the start", func() (jsontext.Value, bool) {
		info, err := started.info(ctx)

		return info, err == nil
	})
	if err != nil {
		return err
	}

	got, ok := member(info, "openTelemetry")
	if !ok {
		return errors.New("/info has no openTelemetry")
	}

	return nil
}

func run(ctx context.Context, r runner, recorded, out string) error {
	err := os.MkdirAll(out, 0o750)
	if err != nil {
		return err
	}

	docs := recording{recorded: recorded, out: out}

	err = errors.Join(
		r.life(ctx, docs),
		r.single(ctx, docs, "limit", setup{limit: true}),
		r.single(ctx, docs, "two", setup{two: true}),
		r.segments(ctx, docs, "segments", "segments", false),
		r.segments(ctx, docs, "segments_broken", "broken", true),
	)
	if err != nil {
		return err
	}

	states, err := otelStates()
	if err != nil {
		return err
	}

	above := recording{recorded: filepath.Dir(recorded), out: out}

	for _, state := range states {
		err = r.otel(ctx, above, state)
		if err != nil {
			return fmt.Errorf("%s: %w", state.name, err)
		}
	}

	return nil
}

func main() {
	if len(os.Args) != 5 {
		fmt.Fprintln(os.Stderr, "usage: go run ./info_config <go-relay-binary> <work-dir> <recorded-dir> <out-dir>")
		os.Exit(2)
	}

	// an interrupt ends the context, so that the containers and relays of this run are removed; a second one kills
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop)

	err := run(ctx, runner{relay: os.Args[1], work: os.Args[2]}, os.Args[3], os.Args[4])

	stop()

	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
