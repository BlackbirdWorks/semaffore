// Command flag_rows records what a built Go relay of semaphore serves of each flag file, and what it says of a refused
// one: flag_file_rows.jsonl, variation_rows.jsonl and flag_file_faults.jsonl of
// crates/semaffore-config/tests/fixtures.
//
//	go run ./flag_rows <go-relay-binary> <work-dir> <fixtures-dir> <rows-out-dir>
//
// The recorded files give the cases, and the answers are written again. A new case is a new row with any answer. Each
// file is the only flag file of a keyed flag set of its own.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"semaffore.invalid/golden/live/relay"
)

const (
	variation = "f:\n  variations:\n    a: %s\n  defaultRule:\n    variation: a\n"
	sentinel  = "zz_last:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"
	request   = `{"context":{"targetingKey":"u"}}`
	// /info lists at most 20 refused sets, so the rows about reasons run 20 to a relay
	listed = 20
)

var errNotServed = errors.New("the relay did not serve")

type served struct {
	Key   string         `json:"key"`
	Value jsontext.Value `json:"value"`
}

type answer struct {
	Flags []served `json:"flags"`
}

type info struct {
	Config struct {
		FlagSources struct {
			Invalid []refusal `json:"invalid"`
		} `json:"flagSources"`
	} `json:"config"`
}

type refusal struct {
	File   string `json:"file"`
	Reason string `json:"reason"`
}

// sets is one relay that serves a flag set for each text.
type sets struct {
	client *http.Client
	base   string
	// the keys of the flag sets of one run; no recorded row holds one
	run string
}

func (s sets) key(i int) string { return s.run + "-" + strconv.Itoa(i) }

// ask is the flags that set i serves, and false when the set is not served.
func (s sets) ask(ctx context.Context, i int) (answer, bool, error) {
	key := s.key(i)

	status, body, err := relay.Do(ctx, s.client, relay.Request{
		Method: http.MethodPost, URL: s.base + "/ofrep/v1/evaluate/flags", Body: request, Key: &key,
	})
	if err != nil || status >= http.StatusBadRequest {
		return answer{}, false, err
	}

	var out answer

	err = json.Unmarshal(body, &out)

	return out, true, err
}

// wait returns when the last set answers: one pass publishes all sets at once.
func (s sets) wait(ctx context.Context, process *relay.Process, last int) error {
	end := time.Now().Add(240 * time.Second)

	for {
		_, ok, err := s.ask(ctx, last)
		if ok && err == nil {
			return nil
		}

		if process.Exited() || time.Now().After(end) {
			return errNotServed
		}

		time.Sleep(100 * time.Millisecond)
	}
}

func write(work string, texts []string, run sets, api, ops int) error {
	files := filepath.Join(work, "files")

	err := errors.Join(os.RemoveAll(work), os.MkdirAll(filepath.Join(files, "flagsets"), 0o750))
	if err != nil {
		return err
	}

	for i, text := range append(slices.Clone(texts), sentinel) {
		set := fmt.Sprintf("name: s%d\napiKeys: [%s]\nflags:\n  - key: f%d.yaml\n", i, run.key(i), i)

		err = errors.Join(
			os.WriteFile(filepath.Join(files, fmt.Sprintf("f%d.yaml", i)), []byte(text), 0o600),
			os.WriteFile(filepath.Join(files, "flagsets", fmt.Sprintf("s%d.yaml", i)), []byte(set), 0o600),
		)
		if err != nil {
			return err
		}
	}

	bootstrap := relay.Bootstrap(files, api) +
		fmt.Sprintf("    - {name: ops, address: \"127.0.0.1:%d\", role: ops}\n", ops)

	return os.WriteFile(filepath.Join(work, "bootstrap.yaml"), []byte(bootstrap), 0o600)
}

// result is what one set served (nil: not served) and why its set file is invalid.
type result struct {
	flags  *answer
	reason *string
}

func (s sets) results(ctx context.Context, ops string, count int) ([]result, error) {
	out := make([]result, count)

	for i := range out {
		flags, ok, err := s.ask(ctx, i)
		if err != nil {
			return nil, err
		}

		if ok {
			out[i].flags = &flags
		}
	}

	status, body, err := relay.Do(ctx, s.client, relay.Request{Method: http.MethodGet, URL: ops})
	if err != nil {
		return nil, err
	}

	if status != http.StatusOK {
		return nil, fmt.Errorf("/info answered %d", status)
	}

	var said info

	err = json.Unmarshal(body, &said)
	if err != nil {
		return nil, fmt.Errorf("read /info: %w", err)
	}

	for _, refused := range said.Config.FlagSources.Invalid {
		for i := range out {
			if refused.File == fmt.Sprintf("control/flagsets/s%d.yaml", i) {
				out[i].reason = &refused.Reason
			}
		}
	}

	return out, nil
}

func serve(ctx context.Context, binary, work string, texts []string) (out []result, err error) {
	api, apiErr := relay.FreePort(ctx)
	ops, opsErr := relay.FreePort(ctx)

	run := sets{client: relay.Client(time.Minute), base: "http://127.0.0.1:" + strconv.Itoa(api), run: rand.Text()}

	err = errors.Join(apiErr, opsErr)
	if err != nil {
		return nil, err
	}

	err = write(work, texts, run, api, ops)
	if err != nil {
		return nil, fmt.Errorf("write the flag files: %w", err)
	}

	cmd := exec.CommandContext(ctx, binary, "--config", filepath.Join(work, "bootstrap.yaml"))

	process, err := relay.Start(cmd, filepath.Join(work, "relay.log"))
	if err != nil {
		return nil, err
	}

	defer func() { err = errors.Join(err, process.Stop(30*time.Second)) }()

	err = run.wait(ctx, process, len(texts))
	if err != nil {
		return nil, fmt.Errorf("%w; see %s/relay.log", err, work)
	}

	return run.results(ctx, "http://127.0.0.1:"+strconv.Itoa(ops)+"/info", len(texts))
}

func run(ctx context.Context, binary, work, fixtures, out string) error {
	err := os.MkdirAll(out, 0o750)
	if err != nil {
		return err
	}

	for _, file := range files() {
		data, err := os.ReadFile(filepath.Join(fixtures, file.name))
		if err != nil {
			return err
		}

		lines := strings.FieldsFunc(string(data), func(r rune) bool { return r == '\n' })

		rows, texts, err := file.read(lines)
		if err != nil {
			return fmt.Errorf("read %s: %w", file.name, err)
		}

		size := len(texts)
		if file.batch > 0 {
			size = file.batch
		}

		var results []result

		for start := 0; start < len(texts); start += size {
			batch := texts[start:min(start+size, len(texts))]

			served, err := serve(ctx, binary, filepath.Join(work, file.name), batch)
			if err != nil {
				return fmt.Errorf("%s: %w", file.name, err)
			}

			results = append(results, served...)
		}

		text, err := answered(lines, rows, results)
		if err != nil {
			return fmt.Errorf("write %s: %w", file.name, err)
		}

		err = os.WriteFile(filepath.Join(out, file.name), text, 0o644)
		if err != nil {
			return err
		}
	}

	return nil
}

func main() {
	if len(os.Args) != 5 {
		fmt.Fprintln(os.Stderr, "usage: go run ./flag_rows <go-relay-binary> <work-dir> <fixtures-dir> <rows-out-dir>")
		os.Exit(2)
	}

	err := run(context.Background(), os.Args[1], os.Args[2], os.Args[3], os.Args[4])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
