// Command sdkwriter uses the Go SDK of semaphore as a control plane does: it writes segments and reads usage counts on
// a Valkey server. The differential test (crates/semaffore/tests/differential.rs) builds and runs it, so both relays
// read data that the real writer made.
//
//	sdkwriter <host:port> < steps.json
//
// The input is one JSON list of steps, done in order; the first that fails ends the program. The output is one JSON
// object for each step.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	segmentstore "github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	usagestore "github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
)

// limit ends a run against a server that does not answer.
const limit = time.Minute

var errStep = errors.New("no such step")

// step is one call of the SDK. Op is set, add, remove (of a segment) or usage (the counts of a flag set).
type step struct {
	Op        string   `json:"op"`
	Prefix    string   `json:"prefix"`
	Segment   string   `json:"segment"`
	Key       string   `json:"key"`
	Layout    string   `json:"layout"`
	Mode      string   `json:"mode"`
	Normalize string   `json:"normalize"`
	Members   []string `json:"members"`
	FlagSet   string   `json:"flagSet"`
}

// answer is what a step gave: the version of the metadata after a write, or the counts by flag.
type answer struct {
	Version int64            `json:"version"`
	Counts  map[string]int64 `json:"counts"`
}

func write(ctx context.Context, client valkey.Client, todo *step) (answer, error) {
	store, err := segmentstore.New(client)
	if err != nil {
		return answer{}, err
	}

	writer, err := segments.New(store, []segments.Definition{{
		Name: todo.Segment, Key: todo.Key, Layout: segments.Layout(todo.Layout), Mode: segments.Mode(todo.Mode),
	}}, segments.WithKeyPrefix(todo.Prefix), segments.WithNormalize(segments.Normalization(todo.Normalize)))
	if err != nil {
		return answer{}, err
	}

	switch todo.Op {
	case "set":
		var opts []segments.CallOption
		if len(todo.Members) == 0 {
			opts = append(opts, segments.WithAllowEmpty())
		}

		_, err = writer.Set(ctx, todo.Segment, todo.Members, opts...)
	case "add":
		_, err = writer.Add(ctx, todo.Segment, todo.Members)
	case "remove":
		_, err = writer.Remove(ctx, todo.Segment, todo.Members)
	default:
		err = fmt.Errorf("%w: %q", errStep, todo.Op)
	}

	if err != nil {
		return answer{}, err
	}

	stats, err := writer.Stat(ctx, todo.Segment)
	if err != nil {
		return answer{}, err
	}

	return answer{Version: stats.Meta.Version}, nil
}

func counts(ctx context.Context, client valkey.Client, todo *step) (answer, error) {
	store, err := usagestore.New(client, usagestore.WithKeyPrefix(todo.Prefix))
	if err != nil {
		return answer{}, err
	}

	totals, err := usage.New(store).FlagsFrom(ctx, time.Now().UTC().Add(-time.Hour), usage.FlagSet{Name: todo.FlagSet})
	if err != nil {
		return answer{}, err
	}

	out := answer{Counts: map[string]int64{}}
	for _, total := range totals {
		out.Counts[total.Flag.Key] = total.Count
	}

	return out, nil
}

func run(ctx context.Context, address string, in io.Reader, out io.Writer) error {
	var steps []step

	decoder := json.NewDecoder(in)
	decoder.DisallowUnknownFields()

	err := decoder.Decode(&steps)
	if err != nil {
		return err
	}

	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{address}, DisableCache: true})
	if err != nil {
		return err
	}
	defer client.Close()

	encoder := json.NewEncoder(out)

	for i := range steps {
		do := write
		if steps[i].Op == "usage" {
			do = counts
		}

		got, err := do(ctx, client, &steps[i])
		if err != nil {
			return fmt.Errorf("step %d: %w", i, err)
		}

		err = encoder.Encode(got)
		if err != nil {
			return err
		}
	}

	return nil
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: sdkwriter <host:port> < steps.json")
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()

	err := run(ctx, os.Args[1], os.Stdin, os.Stdout)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
