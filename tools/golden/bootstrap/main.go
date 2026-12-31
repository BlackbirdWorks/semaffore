// Command bootstrap writes the rows of crates/semaffore-config/tests/fixtures/golden/bootstrap_rows.jsonl.b64 (live/bootstrap_refresh stores
// them as base64): for each document,
// whether semaphore's own loader (bootstrap.Parse plus the flag source check of Load) accepts it and, when it refuses,
// the dotted paths of its errors.
//
// A row is either a literal document ({"name","doc"}, from literals.json) or a one-key mutation of the base document
// ({"name","op","path","value"}; op is set, delete or add). The package is internal to semaphore, so run it from a copy
// inside the semaphore tree: see README.md in this directory and live/bootstrap_refresh.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

type row struct {
	Name  string   `json:"name"`
	Doc   *string  `json:"doc,omitempty"`
	Op    string   `json:"op,omitempty"`
	Path  []any    `json:"path,omitempty"`
	Value any      `json:"value,omitempty"`
	Go    string   `json:"go"`
	Paths []string `json:"paths,omitempty"`
	Text  string   `json:"text,omitempty"`
}

func decode(raw []byte) any {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		panic(err)
	}
	return v
}

// walk visits every node of the document with its path.
func walk(node any, path []any, visit func(path []any, node any)) {
	visit(path, node)
	switch n := node.(type) {
	case map[string]any:
		keys := make([]string, 0, len(n))
		for k := range n {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			walk(n[k], append(append([]any{}, path...), k), visit)
		}
	case []any:
		for i, e := range n {
			walk(e, append(append([]any{}, path...), i), visit)
		}
	}
}

func clone(v any) any {
	b, _ := json.Marshal(v)
	return decode(b)
}

func apply(doc any, op string, path []any, value any) any {
	if len(path) == 0 {
		return value
	}
	switch n := doc.(type) {
	case map[string]any:
		key := path[0].(string)
		if len(path) == 1 {
			if op == "delete" {
				delete(n, key)
			} else {
				n[key] = value
			}
			return n
		}
		n[key] = apply(n[key], op, path[1:], value)
		return n
	case []any:
		i := int(path[0].(int))
		if len(path) == 1 {
			if op == "delete" {
				return append(n[:i:i], n[i+1:]...)
			}
			n[i] = value
			return n
		}
		n[i] = apply(n[i], op, path[1:], value)
		return n
	}
	return doc
}

func render(base any, r row) string {
	if r.Doc != nil {
		return *r.Doc
	}
	if r.Op == "none" {
		out, _ := json.Marshal(base)
		return string(out)
	}
	doc := clone(base)
	path := make([]any, len(r.Path))
	for i, p := range r.Path {
		if f, ok := p.(float64); ok {
			path[i] = int(f)
		} else {
			path[i] = p
		}
	}
	if r.Op == "add" {
		doc = apply(doc, "set", append(append([]any{}, path...), "zzUnknown"), json.Number("1"))
	} else {
		doc = apply(doc, r.Op, path, r.Value)
	}
	out, _ := json.Marshal(doc)
	return string(out)
}

func collect(err error, paths *[]string) {
	if err == nil {
		return
	}
	var multi interface{ Unwrap() []error }
	if errors.As(err, &multi) {
		for _, e := range multi.Unwrap() {
			collect(e, paths)
		}
		return
	}
	var be *bootstrap.Error
	if errors.As(err, &be) {
		*paths = append(*paths, be.Path)
		return
	}
	*paths = append(*paths, "")
}

func run(doc string) (string, []string, string) {
	opts := bootstrap.LoadOptions{
		AllowInlineSecrets: false,
		LookupEnv: func(name string) (string, bool) {
			if len(name) == 1 {
				return "x", true
			}
			return "", false
		},
		ReadFile: func(string) ([]byte, error) { return []byte("x"), nil },
	}
	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	if err == nil && !cfg.HasFlagSources() {
		err = &bootstrap.Error{Path: "flagSets", Err: bootstrap.ErrNoFlagSets}
	}
	if err == nil {
		return "accept", nil, ""
	}
	var paths []string
	collect(err, &paths)
	sort.Strings(paths)
	return "refuse", paths, err.Error()
}

var scalars = []any{
	"", 0, -1, 4294967296, 99999999999, "bogus", true, false, []any{}, map[string]any{}, nil,
	"500ms", "2m", "11s", "1h", "16GiB", "0", "a b", "u@h:6379", "h:0", "h:65536", "x.txt", "/x", "not a url",
	"a/..", "dir/", "21", 21, 1.5,
}

func main() {
	baseRaw, _ := os.ReadFile(os.Args[1])
	litRaw, _ := os.ReadFile(os.Args[2])
	base := decode(baseRaw)
	var rows []row
	var lits []row
	if err := json.Unmarshal(litRaw, &lits); err != nil {
		panic(err)
	}
	rows = append(rows, row{Name: "base", Op: "none"})
	rows = append(rows, lits...)
	walk(base, nil, func(path []any, node any) {
		if len(path) == 0 {
			return
		}
		label := strings.Trim(fmt.Sprint(path), "[]")
		rows = append(rows, row{Name: "delete " + label, Op: "delete", Path: path})
		for _, v := range scalars {
			b, _ := json.Marshal(v)
			rows = append(rows, row{Name: "set " + label + "=" + string(b), Op: "set", Path: path, Value: v})
		}
	})
	walk(base, nil, func(path []any, node any) {
		if _, ok := node.(map[string]any); ok {
			rows = append(rows, row{Name: "add unknown to " + strings.Trim(fmt.Sprint(path), "[]"), Op: "add", Path: path})
		}
	})
	extra, _ := os.ReadFile(os.Args[3])
	var ops []row
	if err := json.Unmarshal(extra, &ops); err != nil {
		panic(err)
	}
	rows = append(rows, ops...)
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	seen := map[string]bool{}
	for _, r := range rows {
		doc := render(base, r)
		if seen[doc] {
			continue
		}
		seen[doc] = true
		r.Go, r.Paths, r.Text = run(doc)
		if err := enc.Encode(r); err != nil {
			fmt.Fprintln(os.Stderr, "writing a row:", err)
			os.Exit(1)
		}
	}
}
