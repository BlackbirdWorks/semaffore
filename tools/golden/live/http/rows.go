package main

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
)

// flags is the flag file of the states "no-sets" to "keyed+public".
const flags = "f:\n  variations:\n    a: 1\n  defaultRule:\n    variation: a\n"

var errNoETag = errors.New("the relay sent no ETag")

type tagRow struct {
	Tag   string `json:"tag"`
	Flags string `json:"flags"`
}

type conditionalRow struct {
	Path    string     `json:"path"`
	Headers [][]string `json:"headers"`
	Status  int        `json:"status"`
	ETag    bool       `json:"etag"`
}

type refusedRow struct {
	State   string     `json:"state"`
	Request string     `json:"request"`
	Route   string     `json:"route"`
	Status  int        `json:"status"`
	Headers [][]string `json:"headers"`
	Body    string     `json:"body"`
}

type stateRow struct {
	State  string `json:"state"`
	Key    string `json:"key"`
	Route  string `json:"route"`
	Status int    `json:"status"`
	Want   string `json:"want"`
}

type secrets struct {
	// test keys: the flag set key, a key no set has, a value sent with no scheme
	key, wrong, raw string
	// the keys of the states of crates/semaffore/tests/relay/key_auth.rs
	k1, k2 string
	// one key with a letter outside ASCII, as UTF-8 and as Latin-1
	utf8, latin1 string
}

// testKeys are kept as base64 so that no scanner takes them for keys.
func testKeys() (secrets, error) {
	var failures []error

	plain := func(text string) string {
		data, err := base64.StdEncoding.DecodeString(text)
		failures = append(failures, err)

		return string(data)
	}

	out := secrets{
		key: plain("dGVuYW50LWtleQ=="), wrong: plain("d3Jvbmc="), raw: plain("cmF3"),
		k1: plain("azE="), k2: plain("azI="), utf8: plain("a8OpeQ=="), latin1: plain("a+l5"),
	}

	return out, errors.Join(failures...)
}

func publicStates(key string) []struct {
	name  string
	files map[string]string
} {
	set := func(name, access string) string {
		return "name: " + name + "\n" + access + "\nflags:\n  - key: f.yaml\n"
	}
	keyed := "apiKeys: [" + key + "]"

	return []struct {
		name  string
		files map[string]string
	}{
		{"no-sets", map[string]string{"f.yaml": flags}},
		{"keyed", map[string]string{"f.yaml": flags, "flagsets/s.yaml": set("s", keyed)}},
		{"public", map[string]string{"f.yaml": flags, "flagsets/s.yaml": set("s", "public: true")}},
		{"keyed+public", map[string]string{
			"f.yaml": flags, "flagsets/s.yaml": set("s", keyed), "flagsets/t.yaml": set("t", "public: true"),
		}},
	}
}

// conditional records what a public set answers to conditional and date headers.
func (r recorder) conditional(ctx context.Context) ([]any, error) {
	var rows []any

	keys, err := testKeys()
	if err != nil {
		return nil, err
	}

	public := publicStates(keys.key)[2]
	err = r.serving(ctx, public.name, public.files, func() error {
		first, err := r.exchange(ctx, "POST", bulk, nil)
		if err != nil {
			return err
		}

		tag, ok := first.has("etag")
		if !ok || len(tag) < 2 {
			return errNoETag
		}

		rows = append(rows, tagRow{Tag: tag, Flags: flags})

		for _, one := range conditionalRequests(tag) {
			answer, err := r.exchange(ctx, "POST", one.path, one.headers)
			if err != nil {
				return err
			}

			sent := [][]string{}
			for _, line := range one.headers {
				sent = append(sent, []string{line.name, base64.StdEncoding.EncodeToString([]byte(line.value))})
			}

			_, tagged := answer.has("etag")
			rows = append(rows, conditionalRow{Path: one.path, Headers: sent, Status: answer.status, ETag: tagged})
		}

		return nil
	})

	return rows, err
}

// unauthorized records the answer to each way of sending a key, for each state of the flag sets.
func (r recorder) unauthorized(ctx context.Context) ([]refusedRow, error) {
	keys, err := testKeys()
	if err != nil {
		return nil, err
	}

	sends := []struct {
		label string
		sent  []header
	}{
		{"none", nil},
		{"wrong", []header{{"X-API-Key", keys.wrong}}},
		{"bearer", []header{{"Authorization", "Bearer " + keys.wrong}}},
		{"raw", []header{{"Authorization", keys.raw}}},
		{"key", []header{{"X-API-Key", keys.key}}},
	}
	routes := []struct{ name, path string }{{"bulk", bulk}, {"single", single}}
	// the date and the two version headers differ by run and by product: the name is kept
	varies := []string{"date", "x-semaphore-version", "x-gofeatureflag-version"}

	var rows []refusedRow

	for _, state := range publicStates(keys.key) {
		err = r.serving(ctx, state.name, state.files, func() error {
			for _, send := range sends {
				for _, route := range routes {
					answer, err := r.exchange(ctx, "POST", route.path, send.sent)
					if err != nil {
						return err
					}

					found := [][]string{}

					for _, one := range answer.headers {
						if slices.Contains(varies, one.name) {
							one.value = ""
						}

						found = append(found, []string{one.name, one.value})
					}

					rows = append(rows, refusedRow{
						State: state.name, Request: send.label, Route: route.name, Status: answer.status,
						Headers: found, Body: string(answer.body),
					})
				}
			}

			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("%s: %w", state.name, err)
		}
	}

	return rows, nil
}

func keyHeaders(keys secrets, label string) ([]header, error) {
	named := map[string]string{
		"k1": keys.k1, "k2": keys.k2, "wrong": keys.wrong, "   ": "   ", "utf8": keys.utf8, "latin1": keys.latin1,
	}

	if value, ok := named[label]; ok {
		return []header{{"X-Api-Key", value}}, nil
	}

	switch label {
	case "b-utf8":
		return []header{{"Authorization", "Bearer " + keys.utf8}}, nil
	case "b-latin1":
		return []header{{"Authorization", "Bearer " + keys.latin1}}, nil
	case "":
		return nil, nil
	}

	return nil, fmt.Errorf("no key labelled %q", label)
}

// wanted is what a row keeps of an answer: the flags or the key served, else the body.
func wanted(route string, answer reply) (string, error) {
	if answer.status != 200 {
		return strings.TrimSpace(string(answer.body)), nil
	}

	var served struct {
		Key   string `json:"key"`
		Flags []struct {
			Key string `json:"key"`
		} `json:"flags"`
	}

	err := json.Unmarshal(answer.body, &served)
	if err != nil {
		return "", fmt.Errorf("read an answer: %w", err)
	}

	if route != "bulk" {
		return "key:" + served.Key, nil
	}

	names := []string{}
	for _, flag := range served.Flags {
		names = append(names, flag.Key)
	}

	slices.Sort(names)

	return "flags:" + strings.Join(names, ","), nil
}

func recordedStates(path string) ([]stateRow, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	var rows []stateRow

	for line := range strings.Lines(string(data)) {
		var row stateRow

		err = json.Unmarshal([]byte(line), &row)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", path, err)
		}

		rows = append(rows, row)
	}

	return rows, nil
}

// authStates answers each row of the recorded file again, one relay for each state.
func (r recorder) authStates(ctx context.Context, recorded string) ([]stateRow, error) {
	keys, err := testKeys()
	if err != nil {
		return nil, err
	}

	rows, err := recordedStates(recorded)
	if err != nil {
		return nil, err
	}

	routes := map[string]string{"single": single, "singleg": bulk + "/g", "bulk": bulk}
	done := map[string]bool{}

	for _, first := range rows {
		if done[first.State] {
			continue
		}

		done[first.State] = true

		files, err := stateFiles(keys, first.State)
		if err != nil {
			return nil, err
		}

		err = r.serving(ctx, first.State, files, func() error {
			for i := range rows {
				if rows[i].State != first.State {
					continue
				}

				path, known := routes[rows[i].Route]
				if !known {
					return fmt.Errorf("a recorded row names the unknown route %q", rows[i].Route)
				}

				err := r.answer(ctx, keys, path, &rows[i])
				if err != nil {
					return err
				}
			}

			return nil
		})
		if err != nil {
			return nil, fmt.Errorf("%s: %w", first.State, err)
		}
	}

	return rows, nil
}

func (r recorder) answer(ctx context.Context, keys secrets, path string, row *stateRow) error {
	headers, err := keyHeaders(keys, row.Key)
	if err != nil {
		return err
	}

	answer, err := r.exchange(ctx, "POST", path, headers)
	if err != nil {
		return err
	}

	row.Status = answer.status
	row.Want, err = wanted(row.Route, answer)

	return err
}
