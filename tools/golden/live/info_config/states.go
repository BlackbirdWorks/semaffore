package main

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"semaffore.invalid/golden/live/relay"
)

const (
	flagA = "on:\n  variations: {a: true, b: false}\n  defaultRule: {variation: a}\n"
	flagB = "on:\n  variations: {a: true, b: false}\n  defaultRule: {variation: b}\n"
	other = "other:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: b}\n"
	// test keys, base64
	keyOne = "a2V5LW9uZQ=="
	keyTwo = "a2V5LXR3bw=="
)

// setup is how the relay of a state differs from the plain one.
type setup struct{ two, limit bool }

// files is a started relay on a file connection, and the directory of its files.
type files struct {
	running

	dir string
}

func prepare(dir string, ports []int, how setup) error {
	files := filepath.Join(dir, "files")
	limit, second, sources := "", "", "    - {connection: control, prefix: flagsets/}\n"

	if how.limit {
		limit = ", maxRequestsPerSecond: 50"
	}

	set, err := setFile("s", keyOne, "{key: f.yaml}")
	err = errors.Join(err, os.RemoveAll(dir), write(files, "f.yaml", flagA), write(files, "flagsets/s.yaml", set))

	if how.two {
		second = "  second: {type: file, path: " + files + "}\n"
		sources += "    - {connection: second, prefix: more/}\n"

		two, keyErr := setFile("t", keyTwo, "{connection: second, key: g.yaml}")
		err = errors.Join(err, keyErr, write(files, "g.yaml", other), write(files, "more/t.yaml", two))
	}

	bootstrap := fmt.Sprintf("version: 2\nconnections:\n  control: {type: file, path: %s%s}\n%s"+
		"flagSets:\n  jitter: 0\n  pollInterval: 1s\n  sources:\n%sserver:\n  listeners:\n%s%s",
		files, limit, second, sources, listener("api", ports[0], ""), listener("ops", ports[1], ", role: ops"))

	return errors.Join(err, write(dir, "bootstrap.yaml", bootstrap))
}

func (r runner) serveFiles(ctx context.Context, name string, how setup) (files, error) {
	dir := filepath.Join(r.work, name)

	ports, err := relay.FreePorts(ctx, 2)
	if err != nil {
		return files{}, err
	}

	err = prepare(dir, ports, how)
	if err != nil {
		return files{}, fmt.Errorf("write the files: %w", err)
	}

	started, err := r.start(ctx, dir, ports[1], nil)

	return files{running: started, dir: filepath.Join(dir, "files")}, err
}

// applied is the object once the first round that holds sets flag sets is applied. A pass is counted before its content
// is applied, so the count of passes alone does not say that.
func (f files) applied(ctx context.Context, sets int) (jsontext.Value, error) {
	return f.until("the first apply", func() (jsontext.Value, bool) {
		got, err := f.config(ctx)
		if err != nil {
			return nil, false
		}

		if _, ok := member(got, "lastApplied"); !ok {
			return nil, false
		}

		var held struct {
			FlagSets []jsontext.Value `json:"flagSets"`
		}

		return got, json.Unmarshal(got, &held) == nil && len(held.FlagSets) == sets
	})
}

// passed is the object once two more passes are done, so that one of them read the files as they are now.
func (f files) passed(ctx context.Context, after, ignored int) (jsontext.Value, error) {
	got, err := f.until("a pass", func() (jsontext.Value, bool) {
		got, err := f.config(ctx)
		if err != nil {
			return nil, false
		}

		passes, err := integer(got, "flagSources", "passes")

		return got, err == nil && passes >= after+2
	})
	if err != nil {
		return nil, err
	}

	count, err := integer(got, "reloads", "ignored")
	if err != nil {
		return nil, err
	}

	return replaced(got, count+ignored, "reloads", "ignored")
}

// settle takes what the order of the goroutines decides at the start of the Go relay back to the recorded value.
// Whether the empty round of the start runs before the first source is read is one ignored reload more or less; with
// both connections, whether the two are applied in one round or in two is one apply and one snapshot more or less. It
// also returns the ignored reloads to add to the later answers of this relay.
func settle(want, got jsontext.Value, both bool) (jsontext.Value, int, error) {
	wantIgnored, wantErr := integer(want, "reloads", "ignored")
	ignored, err := integer(got, "reloads", "ignored")

	if err = errors.Join(wantErr, err); err != nil {
		return nil, 0, err
	}

	offset := wantIgnored - ignored
	if offset != 0 && offset != 1 {
		return got, 0, nil
	}

	got, err = replaced(got, wantIgnored, "reloads", "ignored")
	if err != nil || !both {
		return got, offset, err
	}

	for _, path := range [][]string{{"reloads", "applied"}, {"snapshot"}} {
		wanted, wantErr := integer(want, path...)
		have, haveErr := integer(got, path...)

		if err = errors.Join(wantErr, haveErr); err != nil {
			return nil, 0, err
		}

		// the snapshot is taken back only with the applies
		if !slices.Contains([]int{0, 1}, wanted-have) {
			break
		}

		got, err = replaced(got, wanted, path...)
		if err != nil {
			return nil, 0, err
		}
	}

	return got, offset, nil
}

// first records the first document of a relay.
func (f files) first(ctx context.Context, docs recording, name string, sets int, both bool) (int, error) {
	got, err := f.applied(ctx, sets)
	if err != nil {
		return 0, err
	}

	want, err := docs.read(name)
	if err != nil {
		return 0, err
	}

	got, offset, err := settle(want, got, both)
	if err != nil {
		return 0, err
	}

	return offset, docs.emit(name, got)
}

type step struct {
	state string
	file  string // "": nothing changes
	text  string // "": the file is removed
}

// change applies a step to the files and records the object after it.
func (f files) change(ctx context.Context, docs recording, one step, offset int) error {
	before, err := f.config(ctx)
	if err != nil {
		return err
	}

	passes, err := integer(before, "flagSources", "passes")

	switch {
	case err != nil || one.file == "":
		// nothing changes: the recorded object is the one after the repair
	case one.text == "":
		err = os.Remove(filepath.Join(f.dir, one.file))
	default:
		err = write(f.dir, one.file, one.text)
	}

	if err != nil {
		return err
	}

	got, err := f.passed(ctx, passes, offset)
	if err != nil {
		return err
	}

	want, err := docs.read(one.state)
	if err != nil {
		return err
	}

	// a pass that met a file being written says so until the next one: a few more passes, then the answer counts
	for range 3 {
		unchanged, err := same(want, got)
		if err != nil {
			return err
		}

		if unchanged {
			break
		}

		passes, err = integer(got, "flagSources", "passes")
		if err != nil {
			return err
		}

		got, err = f.passed(ctx, passes, offset)
		if err != nil {
			return err
		}
	}

	return docs.emit(one.state, got)
}

// life records the states that one relay goes through as its files change.
func (r runner) life(ctx context.Context, docs recording) (err error) {
	served, err := r.serveFiles(ctx, "life", setup{})
	if err != nil {
		return err
	}

	defer func() { err = errors.Join(err, served.process.Stop(30*time.Second)) }()

	offset, err := served.first(ctx, docs, "fresh", 1, false)
	if err != nil {
		return err
	}

	for _, one := range []step{
		{"changed", "f.yaml", flagB},
		{"invalid", "f.yaml", "on: [unclosed\n"},
		{"repaired", "f.yaml", flagA},
		{"sighup", "", ""},
		{"invalid_set", "flagsets/s.yaml", "name: [\n"},
		{"removed_set", "flagsets/s.yaml", ""},
	} {
		err = served.change(ctx, docs, one, offset)
		if err != nil {
			return fmt.Errorf("%s: %w", one.state, err)
		}
	}

	return nil
}

// single records the state of a relay at its start.
func (r runner) single(ctx context.Context, docs recording, name string, how setup) (err error) {
	served, err := r.serveFiles(ctx, name, how)
	if err != nil {
		return err
	}

	defer func() { err = errors.Join(err, served.process.Stop(30*time.Second)) }()

	sets := 1
	if how.two {
		sets = 2
	}

	_, err = served.first(ctx, docs, name, sets, how.two)

	return err
}
