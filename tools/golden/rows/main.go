// Command rows extracts every rule string literal of semaphore's rules tests and evaluates each one with the Go parser
// against a fixed set of contexts. Usage: go run main.go <semaphore>/rules > rows.json
package main

import (
	"encoding/json"
	"go/scanner"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/blackbirdworks/semaphore/rules/parser"
)

var files = []string{
	"evaluate_test.go", "parser/parse_simple_test.go", "parser/compiled_test.go", "parser/parse_syntax_test.go",
	"parser/limits_test.go", "parser/segment_test.go", "parser/in_set_test.go", "parser/attr_path_test.go",
	"parser/key_string_test.go",
}

var keywords = []string{" eq ", " ne ", " co ", " sw ", " ew ", " in ", " pr", " gt ", " lt ", " ge ", " le ", " == ", " != ", " < ", " > "}

func literals(path string) []string {
	src, err := os.ReadFile(path)
	if err != nil {
		panic(err)
	}
	fset := token.NewFileSet()
	file := fset.AddFile(path, fset.Base(), len(src))
	var s scanner.Scanner
	s.Init(file, src, nil, 0)
	var out []string
	for {
		_, tok, lit := s.Scan()
		if tok == token.EOF {
			return out
		}
		if tok == token.STRING {
			if v, err := strconv.Unquote(lit); err == nil {
				out = append(out, v)
			}
		}
	}
}

func contexts() []map[string]any {
	deep := map[string]any{"a": map[string]any{"b": map[string]any{"c": "x"}}}
	return []map[string]any{
		{},
		{"x": "abc", "y": "abd", "env": "pro", "company": "my-company", "a": 1, "b": 2, "c": "c"},
		{"x": 1, "y": 2, "age": 30, "score": 8.5, "n": 0, "a": map[string]any{"b": 2}},
		{"x": 1.5, "y": -3, "a": deep["a"], "version": "1.2.3", "appVersion": "2.0.0"},
		{"x": true, "y": false, "tags": []any{"a", "b"}, "list": []any{1, 2, 3}},
		{"x": []any{"abc", "def"}, "y": []any{}, "email": "user@example.com", "name": "Zed"},
		{"x": nil, "y": "ABC", "key": "user-1", "targetingKey": "user-1", "country": "FR"},
		{"key": "café", "targetingKey": "café", "x": "CAFÉ", "a": map[string]any{"b": "user-1"}},
		{"x": "2024-05-01T10:00:00Z", "y": "2025-01-01T00:00:00Z", "date": "2024-05-01"},
		{"x": 9007199254740993, "y": 18446744073709551615.0, "a": 1, "b": "1"},
		{"a": deep["a"], "key": "Zed", "targetingKey": "Zed"},
	}
}

type row struct {
	Name    string         `json:"name"`
	Query   string         `json:"query"`
	Context map[string]any `json:"context"`
	Want    any            `json:"want"`
	States  string         `json:"states,omitempty"` // segment rules: every term has this membership
}

func main() {
	root := os.Args[1]
	seen := map[string]bool{}
	var rules []string
	for _, f := range files {
		for _, lit := range literals(filepath.Join(root, f)) {
			if len(lit) > 400 || seen[lit] {
				continue
			}
			ok := false
			for _, k := range keywords {
				if strings.Contains(lit+" ", k) {
					ok = true
					break
				}
			}
			if ok {
				seen[lit] = true
				rules = append(rules, lit)
			}
		}
	}
	sort.Strings(rules)
	var rows []row
	for _, rule := range rules {
		ev, err := parser.NewEvaluator(rule)
		if err != nil {
			rows = append(rows, row{Name: "parse error", Query: rule, Context: map[string]any{}, Want: "error"})
			continue
		}
		if ev.HasSegments() {
			// a rule with segment terms: every term unknown, notMember, member (the three states of the engine)
			for _, st := range []parser.SegmentState{parser.SegmentUnknown, parser.SegmentNotMember, parser.SegmentMember} {
				for i, c := range contexts() {
					states := make([]parser.SegmentState, len(ev.SegmentTerms()))
					for j := range states {
						states[j] = st
					}
					m, perr := ev.ProcessSegments(c, states)
					want := "error"
					if perr == nil {
						want = map[parser.Match]string{parser.MatchYes: "yes", parser.MatchNo: "no", parser.MatchUnknown: "unknown"}[m]
					}
					rows = append(rows, row{Name: "ctx " + strconv.Itoa(i), Query: rule, Context: c, Want: want, States: st.String()})
				}
			}
			continue
		}
		for i, c := range contexts() {
			got, perr := ev.Process(c)
			var want any = got
			if perr != nil {
				want = "error"
			}
			rows = append(rows, row{Name: "ctx " + strconv.Itoa(i), Query: rule, Context: c, Want: want})
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "")
	if err := enc.Encode(rows); err != nil {
		panic(err)
	}
	os.Stderr.WriteString("rules: " + strconv.Itoa(len(rules)) + " rows: " + strconv.Itoa(len(rows)) + "\n")
}
