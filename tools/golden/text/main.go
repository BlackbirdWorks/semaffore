// Command text runs rule texts with line breaks through semaphore's one-line form (`evalcore.StrTrim`) and its parser,
// and prints one row for each: the text, its one-line form, whether the parser accepts the text as written, whether it
// accepts the one-line form, and the answer of the one-line form for a few contexts.
// Usage: go run main.go > rule_text_rows.json
package main

import (
	"encoding/json"
	"os"
	"strings"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/rules/parser"
)

type row struct {
	Rule       string    `json:"rule"`
	Trim       string    `json:"trim"`
	Parses     bool      `json:"parses"`
	TrimParses bool      `json:"trimParses"`
	Evals      []evalRow `json:"evals,omitempty"`
}

type evalRow struct {
	Context map[string]any `json:"context"`
	Want    any            `json:"want"`
}

func rules() []string {
	base := "a eq 1 and b eq 1"
	out := []string{}
	// a line break at every position of one rule
	for i := 0; i <= len(base); i++ {
		out = append(out, base[:i]+"\n"+base[i:])
	}
	out = append(out,
		"a eq 1 and  \n b eq 1",
		"(a eq 1\nand b eq 1)",
		"(\na eq 1)",
		"(a eq 1\n)",
		"a in [1,\n2]",
		"a in [1, \n2]",
		"a pr\nand b pr",
		"a eq 1 and\r\nb eq 1",
		"a eq 1 and\rb eq 1",
		"a eq 1 and\tb eq 1",
		"a\t\neq 1",
		"\n\n a eq 1\n\n",
		"a eq 1 and \n\n b eq 1",
		"a eq 1\n  and b eq 1",
		"a eq 1 \n  and b eq 1",
		"a in [\"x\",\n\"y\"]",
		"a in [\"x\", \"y\"\n]",
		"a in (1\n)",
		"not(a eq 1\n)",
		"not\n(a eq 1)",
		"n eq \"a\nb\"",
		"n eq \"a\n  b\"",
		"n eq \"a \nb\"",
		"n eq \"a\n\nb\"",
		"n eq \"a\r\nb\"",
		"n eq \"a\\\"\nb\"",
		"n eq \"a\\\nb\"",
		"n co \"a\nb\"",
		"n sw \"a\nb\"",
		"n ew \"a\nb\"",
		"n in [\"a\nb\"]",
		"n in [\"a\nb\", \"c\"]",
		"n eq \"a\nb\" and m eq \"c\nd\"",
		"n eq \"a\"\nand m eq \"b\"",
		"n eq \"a\" and\nm eq \"b\"",
		"m eq 1 and\nn eq \"a\nb\"",
		"n eq \"a\nb\"\n",
		"  n eq \"a\n  b\"",
		"n eq \"a   \n   b\"",
		"n eq \"line one\nline two\"",
		"n eq \"\nab\"",
		"n eq \"ab\n\"",
	)
	return out
}

func contexts() []map[string]any {
	return []map[string]any{
		{"a": 1, "b": 1, "m": "c d", "n": "a b"},
		{"a": 1, "b": 2, "m": "c\nd", "n": "a\nb"},
		{"a": 2, "b": 1, "m": "cd", "n": "a  b"},
		{"n": "a\n  b", "m": "b"},
		{"n": "line one line two"},
		{"n": "a b c"},
		{"n": " ab"},
		{"n": "ab "},
		{"n": "a\"  b", "m": "a"},
	}
}

func main() {
	var rows []row
	for _, rule := range rules() {
		trim := evalcore.StrTrim(rule)
		_, rawErr := parser.NewEvaluator(rule)
		ev, trimErr := parser.NewEvaluator(trim)
		r := row{Rule: rule, Trim: trim, Parses: rawErr == nil, TrimParses: trimErr == nil}
		if trimErr == nil && !strings.Contains(rule, "segment") {
			for _, c := range contexts() {
				got, err := ev.Process(c)
				var want any = got
				if err != nil {
					want = "error"
				}
				r.Evals = append(r.Evals, evalRow{Context: c, Want: want})
			}
		}
		rows = append(rows, r)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(rows); err != nil {
		panic(err)
	}
}
