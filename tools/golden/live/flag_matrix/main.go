// Command flag_matrix builds one flag file for each field of the flag model and each way a YAML value can be written,
// serves each from its own keyed flag set of a built Go relay of semaphore, and writes one row for each file: the rows
// of crates/semaffore-eval/tests/fixtures/golden/flag_matrix_rows.jsonl.
//
//	go run ./flag_matrix <go-relay-binary> <work-dir> <rows-out.jsonl> [port]
//
// A row holds the slot s, the text y, whether the relay served it (ok) and, when it did, the answers a of the bulk route
// for two contexts (the second one makes the rules of the files match). The flag key of each file is made unique
// (c<n>_f) for the relay and written as f in the row. Numbers are kept as the text the relay wrote.
package main

import (
	"bytes"
	"cmp"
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

	"semaffore.invalid/golden/live/pyjson"
	"semaffore.invalid/golden/live/relay"
)

type row struct {
	Slot string `json:"s"`
	YAML string `json:"y"`
	OK   bool   `json:"ok"`
	// null for a set that is not served
	Answer *[][]jsontext.Value `json:"a"`
}

// withoutKey is the answered flag without its key, its other members in the order the relay wrote them.
func withoutKey(flag jsontext.Value) (string, jsontext.Value, error) {
	var (
		key string
		out bytes.Buffer
	)

	in := jsontext.NewDecoder(bytes.NewReader(flag))
	enc := jsontext.NewEncoder(&out, jsontext.PreserveRawStrings(true))

	_, err := in.ReadToken()
	err = errors.Join(err, enc.WriteToken(jsontext.BeginObject))

	for err == nil && in.PeekKind() != jsontext.KindEndObject {
		var name, value jsontext.Value

		name, err = in.ReadValue()
		if err != nil {
			break
		}

		name = name.Clone()

		value, err = in.ReadValue()
		if err != nil {
			break
		}

		if string(name) == `"key"` {
			err = json.Unmarshal(value, &key)
		} else {
			err = errors.Join(enc.WriteValue(name), enc.WriteValue(value))
		}
	}

	err = errors.Join(err, enc.WriteToken(jsontext.EndObject))

	return key, bytes.TrimSpace(out.Bytes()), err
}

// flags are the answered flags of a bulk answer in the order of their keys, each without its key.
func flags(body []byte) ([]jsontext.Value, error) {
	var answer struct {
		Flags []jsontext.Value `json:"flags"`
	}

	err := json.Unmarshal(body, &answer)
	if err != nil {
		return nil, fmt.Errorf("read a bulk answer: %w", err)
	}

	type flag struct {
		key  string
		rest jsontext.Value
	}

	all := make([]flag, len(answer.Flags))
	for i, one := range answer.Flags {
		all[i].key, all[i].rest, err = withoutKey(one)
		if err != nil {
			return nil, fmt.Errorf("read an answered flag: %w", err)
		}
	}

	slices.SortStableFunc(all, func(a, b flag) int { return cmp.Compare(a.key, b.key) })

	out := make([]jsontext.Value, len(all))
	for i, one := range all {
		out[i] = one.rest
	}

	return out, nil
}

// answers are the flags for both contexts, and nil when the set is not served.
func answers(ctx context.Context, client *http.Client, url, key string) ([][]jsontext.Value, error) {
	var out [][]jsontext.Value

	for _, body := range []string{`{"context":{"targetingKey":"u"}}`, `{"context":{"targetingKey":"u","k":"x"}}`} {
		status, data, err := relay.Do(ctx, client,
			relay.Request{Method: http.MethodPost, URL: url, Body: body, Key: &key})
		if err != nil || status != http.StatusOK {
			return nil, err
		}

		served, err := flags(data)
		if err != nil {
			return nil, err
		}

		out = append(out, served)
	}

	return out, nil
}

func write(work string, all []matrixCase, keys []string, port int) error {
	files := filepath.Join(work, "files")

	err := errors.Join(os.RemoveAll(files), os.MkdirAll(filepath.Join(files, "flagsets"), 0o750))
	if err != nil {
		return err
	}

	for i, one := range all {
		text := strings.ReplaceAll(one.yaml, "@", fmt.Sprintf("c%d_", i))
		set := fmt.Sprintf("name: s%d\napiKeys: [%s]\nflags:\n  - key: f%d.yaml\n", i, keys[i], i)

		err = errors.Join(
			os.WriteFile(filepath.Join(files, fmt.Sprintf("f%d.yaml", i)), []byte(text), 0o600),
			os.WriteFile(filepath.Join(files, "flagsets", fmt.Sprintf("s%d.yaml", i)), []byte(set), 0o600),
		)
		if err != nil {
			return err
		}
	}

	return os.WriteFile(filepath.Join(work, "bootstrap.yaml"), []byte(relay.Bootstrap(files, port)), 0o600)
}

// wait gives the relay time to listen, and then to read every file.
func wait(ctx context.Context, client *http.Client, base string) {
	for range 100 {
		time.Sleep(200 * time.Millisecond)

		_, _, err := relay.Do(ctx, client, relay.Request{Method: http.MethodGet, URL: base + "/readyz"})
		if err == nil {
			break
		}
	}

	time.Sleep(8 * time.Second)
}

func rows(ctx context.Context, base string, all []matrixCase, keys []string) ([]byte, error) {
	client := relay.Client(30 * time.Second)
	wait(ctx, client, base)

	var out bytes.Buffer

	for i, one := range all {
		served, err := answers(ctx, client, base+"/ofrep/v1/evaluate/flags", keys[i])
		if err != nil {
			return nil, fmt.Errorf("case %d: %w", i, err)
		}

		answered := row{Slot: one.slot, YAML: strings.ReplaceAll(one.yaml, "@", ""), OK: served != nil}
		if answered.OK {
			answered.Answer = &served
		}

		line, err := pyjson.Marshal(answered)
		if err != nil {
			return nil, err
		}

		out.Write(line)
		out.WriteByte('\n')
	}

	return out.Bytes(), nil
}

func run(ctx context.Context, binary, work, out string, port int) (err error) {
	all := matrix()

	keys := make([]string, len(all))
	for i := range keys {
		// a key of this run only
		keys[i] = rand.Text()
	}

	err = write(work, all, keys, port)
	if err != nil {
		return fmt.Errorf("write the flag files: %w", err)
	}

	cmd := exec.CommandContext(ctx, binary, "--config", filepath.Join(work, "bootstrap.yaml"))

	process, err := relay.Start(cmd, filepath.Join(work, "relay.log"))
	if err != nil {
		return err
	}

	defer func() { err = errors.Join(err, process.Stop(10*time.Second)) }()

	text, err := rows(ctx, "http://127.0.0.1:"+strconv.Itoa(port), all, keys)
	if err != nil {
		return err
	}

	return os.WriteFile(out, text, 0o644)
}

func port(ctx context.Context, args []string) (int, error) {
	if len(args) > 4 {
		return strconv.Atoi(args[4])
	}

	return relay.FreePort(ctx)
}

func main() {
	if len(os.Args) < 4 || len(os.Args) > 5 {
		fmt.Fprintln(os.Stderr, "usage: go run ./flag_matrix <go-relay-binary> <work-dir> <rows-out.jsonl> [port]")
		os.Exit(2)
	}

	ctx := context.Background()

	listen, err := port(ctx, os.Args)
	if err == nil {
		err = run(ctx, os.Args[1], os.Args[2], os.Args[3], listen)
	}

	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
