package main

import (
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
)

// snapshot is snapshot.json; its member snapshot is the manifest as base64.
type snapshot struct {
	Snapshot []byte         `json:"snapshot"`
	Version  jsontext.Value `json:"version"`
	Objects  jsontext.Value `json:"objects"`
}

func readSnapshot(directory string) (snapshot, []string, error) {
	var (
		out     snapshot
		members map[string]jsontext.Value
	)

	data, err := os.ReadFile(filepath.Join(directory, "snapshot.json"))
	if err != nil {
		return out, nil, err
	}

	err = errors.Join(json.Unmarshal(data, &out), json.Unmarshal(data, &members))
	if err != nil {
		return out, nil, fmt.Errorf("read snapshot.json: %w", err)
	}

	return out, slices.Sorted(maps.Keys(members)), nil
}

func manifest(directory string) (string, error) {
	out, _, err := readSnapshot(directory)

	return string(out.Snapshot), err
}

// shared is what two runs share: the version, the objects and the manifest without its times and generation.
type shared struct {
	Version  string
	Objects  map[string]string
	Members  []string
	Snapshot any
	Listed   any
	Lines    []string
}

func objects(directory string, encoded bool) (map[string]string, error) {
	out := map[string]string{}
	folder := filepath.Join(directory, "objects")

	entries, err := os.ReadDir(folder)
	if errors.Is(err, fs.ErrNotExist) {
		return out, nil
	}

	for _, entry := range entries {
		data, readErr := os.ReadFile(filepath.Join(folder, entry.Name()))
		if readErr == nil && encoded {
			data, readErr = base64.StdEncoding.DecodeString(strings.TrimSpace(string(data)))
		}

		out[entry.Name()], err = string(data), errors.Join(err, readErr)
	}

	return out, err
}

func comparable(directory string, encoded bool) (shared, error) {
	var out shared

	version, err := os.ReadFile(filepath.Join(directory, "VERSION"))
	if err != nil {
		return out, err
	}

	saved, members, err := readSnapshot(directory)
	if err != nil {
		return out, err
	}

	out.Version, out.Members = string(version), members
	err = errors.Join(json.Unmarshal(saved.Version, &out.Snapshot), json.Unmarshal(saved.Objects, &out.Listed))

	for line := range strings.SplitSeq(string(saved.Snapshot), "\n") {
		trimmed := strings.TrimSpace(line)
		byRun := slices.ContainsFunc([]string{"generation:", "createdAt:", "modified:"}, func(prefix string) bool {
			return strings.HasPrefix(trimmed, prefix)
		})

		if !byRun {
			out.Lines = append(out.Lines, line)
		}
	}

	held, objectsErr := objects(directory, encoded)
	out.Objects = held

	return out, errors.Join(err, objectsErr)
}

func copyFile(from, to string) error {
	data, err := os.ReadFile(from)
	if err != nil {
		return err
	}

	return os.WriteFile(to, data, 0o644)
}

// gather copies the cache of site to the directory fresh: the version, the snapshot and the objects its manifest names.
func gather(raw, fresh string, encode bool) error {
	err := errors.Join(os.MkdirAll(fresh, 0o750),
		copyFile(filepath.Join(raw, "VERSION"), filepath.Join(fresh, "VERSION")),
		copyFile(filepath.Join(raw, "snapshot.json"), filepath.Join(fresh, "snapshot.json")))
	if err != nil {
		return err
	}

	text, err := manifest(raw)
	if err != nil {
		return err
	}

	for line := range strings.SplitSeq(text, "\n") {
		_, value, found := strings.Cut(line, "value: ")
		if !found {
			continue
		}

		name := strings.Trim(strings.TrimSpace(value), `"`)

		data, err := os.ReadFile(filepath.Join(raw, "objects", name))
		if err != nil {
			return err
		}

		if encode {
			name += ".b64"
			data = []byte(base64.StdEncoding.EncodeToString(data) + "\n")
		}

		err = errors.Join(os.MkdirAll(filepath.Join(fresh, "objects"), 0o750),
			os.WriteFile(filepath.Join(fresh, "objects", name), data, 0o644))
		if err != nil {
			return err
		}
	}

	return nil
}

// emit writes the cache of site to out, or the recorded directory itself when the two do not differ.
func emit(site, recorded, out string, encode bool) error {
	fresh := filepath.Join(site, "new")

	err := gather(filepath.Join(site, "cache"), fresh, encode)
	if err != nil {
		return err
	}

	was, wasErr := comparable(recorded, encode)
	is, isErr := comparable(fresh, encode)

	if err = errors.Join(wasErr, isErr); err != nil {
		return err
	}

	from := fresh
	if reflect.DeepEqual(was, is) {
		from = recorded
	}

	return os.CopyFS(out, os.DirFS(from))
}
