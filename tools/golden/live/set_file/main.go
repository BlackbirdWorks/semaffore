// Command set_file records, for each way an API key, public and a few other fields of a flag set file can be written,
// whether a built Go relay of semaphore serves the set without a key and which candidate keys open it: the rows of
// crates/semaffore-config/tests/fixtures/golden/set_file_rows.jsonl.b64.
//
//	go run ./set_file <go-relay-binary> <work-dir> <rows-out.jsonl[.b64]>
//
// Each file is a flag set of its own relay. A row holds the name, the text (base64), whether the set is public and, for
// each candidate key (base64), whether it opened the set. The rows are written as base64 for an output name that ends
// in .b64.
package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"semaffore.invalid/golden/live/pyjson"
	"semaffore.invalid/golden/live/relay"
)

const (
	flag     = "pf:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"
	request  = `{"context":{"targetingKey":"u"}}`
	workers  = 8
	attempts = 3
	// lines of a recording stored as base64, as `base64 -w 76` writes them
	width = 76
)

// errPortTaken is another process that took the port between the probe and the bind of the relay.
var errPortTaken = errors.New("the port was taken")

type row struct {
	Name   string  `json:"name"`
	Text   string  `json:"text"`
	Public bool    `json:"public"`
	Keys   [][]any `json:"keys"`
}

type recorder struct {
	relay string
	work  string
}

func encode(text string) string { return base64.StdEncoding.EncodeToString([]byte(text)) }

// set is one relay that serves one flag set file.
type set struct {
	ctx    context.Context
	client *http.Client
	base   string
}

func (s set) opens(key *string) (bool, error) {
	status, _, err := relay.Do(s.ctx, s.client,
		relay.Request{Method: http.MethodPost, URL: s.base + "/ofrep/v1/evaluate/flags", Body: request, Key: key})

	return status == http.StatusOK, err
}

// settle waits for the relay. A refused set never makes it ready: after a while it is asked as it is.
func (s set) settle(process *relay.Process) {
	end := time.Now().Add(40 * time.Second)

	var listening time.Time

	for time.Now().Before(end) && !process.Exited() {
		status, _, err := relay.Do(s.ctx, s.client, relay.Request{Method: http.MethodGet, URL: s.base + "/readyz"})
		if err == nil {
			if listening.IsZero() {
				listening = time.Now()
			}

			if status == http.StatusOK || time.Since(listening) > 6*time.Second {
				break
			}
		}

		time.Sleep(100 * time.Millisecond)
	}

	time.Sleep(700 * time.Millisecond)
}

func (s set) answers(c flagSet) (row, error) {
	public, err := s.opens(nil)
	if err != nil {
		return row{}, err
	}

	out := row{Name: c.name, Text: encode(c.text), Public: public, Keys: [][]any{}}

	for _, key := range candidates(c.written) {
		opened, err := s.opens(&key)
		if err != nil {
			return row{}, err
		}

		out.Keys = append(out.Keys, []any{encode(key), opened})
	}

	return out, nil
}

func prepare(dir, text string, port int) error {
	return errors.Join(
		os.RemoveAll(dir),
		os.MkdirAll(filepath.Join(dir, "flagsets"), 0o750),
		os.WriteFile(filepath.Join(dir, "f.yaml"), []byte(flag), 0o600),
		os.WriteFile(filepath.Join(dir, "flagsets", "s.yaml"), []byte(text), 0o600),
		os.WriteFile(dir+".boot.yaml", []byte(relay.Bootstrap(dir, port)), 0o600),
	)
}

func (r recorder) serveOnce(ctx context.Context, index int, c flagSet) (out row, err error) {
	dir := filepath.Join(r.work, "set-"+strconv.Itoa(index))

	port, err := relay.FreePort(ctx)
	if err != nil {
		return row{}, err
	}

	err = prepare(dir, c.text, port)
	if err != nil {
		return row{}, fmt.Errorf("write the files of %s: %w", c.name, err)
	}

	// the relay sees no variable but the one that names its bootstrap file
	cmd := exec.CommandContext(ctx, r.relay)
	cmd.Env = []string{"SEMAPHORE_CONFIG=" + dir + ".boot.yaml"}

	process, err := relay.Start(cmd, dir+".log")
	if err != nil {
		return row{}, err
	}

	defer func() {
		err = errors.Join(err, process.Stop(15*time.Second), os.RemoveAll(dir))
	}()

	served := set{ctx: ctx, client: relay.Client(30 * time.Second), base: "http://127.0.0.1:" + strconv.Itoa(port)}
	served.settle(process)

	if process.Exited() {
		said, readErr := os.ReadFile(dir + ".log")
		if readErr == nil && bytes.Contains(said, []byte("address already in use")) {
			return row{}, errPortTaken
		}
	}

	return served.answers(c)
}

func (r recorder) serve(ctx context.Context, index int, c flagSet) (row, error) {
	var (
		out row
		err error
	)

	for range attempts {
		out, err = r.serveOnce(ctx, index, c)
		if !errors.Is(err, errPortTaken) {
			break
		}
	}

	if err != nil {
		return row{}, fmt.Errorf("%s: %w", c.name, err)
	}

	return out, nil
}

func (r recorder) record(ctx context.Context, sets []flagSet) ([]byte, error) {
	var group sync.WaitGroup

	lines := make([][]byte, len(sets))
	failures := make([]error, len(sets))
	slots := make(chan struct{}, workers)

	for i, c := range sets {
		slots <- struct{}{}

		group.Go(func() {
			defer func() { <-slots }()

			out, err := r.serve(ctx, i, c)
			if err == nil {
				lines[i], err = pyjson.Marshal(out)
			}

			failures[i] = err
		})
	}

	group.Wait()

	err := errors.Join(failures...)
	if err != nil {
		return nil, err
	}

	return append(bytes.Join(lines, []byte("\n")), '\n'), nil
}

func wrapped(text []byte) []byte {
	var out bytes.Buffer

	for line := range slices.Chunk([]byte(base64.StdEncoding.EncodeToString(text)), width) {
		out.Write(line)
		out.WriteByte('\n')
	}

	return out.Bytes()
}

func run(ctx context.Context, binary, work, out string) error {
	err := os.MkdirAll(work, 0o750)
	if err != nil {
		return err
	}

	sets, err := flagSets()
	if err != nil {
		return err
	}

	rows, err := recorder{relay: binary, work: work}.record(ctx, sets)
	if err != nil {
		return err
	}

	if strings.HasSuffix(out, ".b64") {
		rows = wrapped(rows)
	}

	return os.WriteFile(out, rows, 0o644)
}

func main() {
	if len(os.Args) != 4 {
		fmt.Fprintln(os.Stderr, "usage: go run ./set_file <go-relay-binary> <work-dir> <rows-out.jsonl[.b64]>")
		os.Exit(2)
	}

	err := run(context.Background(), os.Args[1], os.Args[2], os.Args[3])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
