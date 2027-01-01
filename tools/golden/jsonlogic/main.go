// Command jsonlogic answers JSON Logic cases with the library that semaphore uses, as semaphore calls it: the rows of
// crates/semaffore-rules/tests/jsonlogic/generated.rs and jsonlogic/corpus.rs. This module names no version of the
// library: it takes the one of the semaphore version it is pinned to. It reads one {"rule","context"} object per line
// on stdin and writes one row per line on stdout, after a first line that names the semaphore version. A recorded file
// is an input too: its first line is left out, its answers are made again. Run it from this directory:
//
//	go run . < <inputs or recorded rows> > <rows>
//
// With two arguments, a row file of the rules tests and its indent, it records that file again instead (rows.go).
//
// A case with a note is a row of the corpus, which has its own rules that compare the value; every other case gets one
// here (pin).
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"runtime/debug"
	"strings"

	"github.com/diegoholiveira/jsonlogic/v3"

	_ "github.com/blackbirdworks/semaphore/rules/parser" // the build names the semaphore version by it
)

// repeats is how often each case is applied: a library answer that changes from run to run is no golden answer.
const repeats = 20

const semaphorePath = "github.com/blackbirdworks/semaphore"

type source struct {
	Semaphore string `json:"semaphore"`
}

type input struct {
	Rule      json.RawMessage `json:"rule"`
	Context   json.RawMessage `json:"context"`
	Note      string          `json:"note"`
	Semaphore string          `json:"semaphore"`
}

type row struct {
	Rule    json.RawMessage `json:"rule"`
	Context json.RawMessage `json:"context"`
	Want    any             `json:"want"`
	Pin     json.RawMessage `json:"pin,omitempty"`
	Pinned  any             `json:"pinned,omitempty"`
	Note    string          `json:"note,omitempty"`
}

func apply(rule, context []byte) (result any, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic")
		}
	}()
	var query any
	var data map[string]any
	if err = json.Unmarshal(rule, &query); err != nil {
		return nil, err
	}
	if err = json.Unmarshal(context, &data); err != nil {
		return nil, err
	}
	data["anonymous"], data["key"], data["targetingKey"] = false, "user", "user"
	return jsonlogic.ApplyInterface(query, data)
}

// truthy is semaphore's isJSONLogicTruthy.
func truthy(result any) bool {
	switch val := result.(type) {
	case nil:
		return false
	case bool:
		return val
	case string:
		return val != ""
	}
	encoded, err := json.Marshal(result)
	if err != nil {
		return false
	}
	switch string(encoded) {
	case "false", "null", `""`, "0", "[]":
		return false
	}
	return true
}

func outcome(rule, context []byte) any {
	if !jsonlogic.IsValid(strings.NewReader(string(rule))) {
		return "invalid"
	}
	result, err := apply(rule, context)
	if err != nil {
		return "error"
	}
	return truthy(result)
}

// pin wraps the rule in === against what the library returned; a list or an object is pinned through cat.
func pin(rule, context []byte) []byte {
	subject := json.RawMessage(rule)
	result, err := apply(rule, context)
	if err != nil {
		return nil
	}
	switch val := result.(type) {
	case nil:
		return nil
	case float64:
		if math.IsNaN(val) || math.IsInf(val, 0) {
			return nil
		}
	case bool, string:
	default:
		subject, _ = json.Marshal(map[string]any{"cat": []any{json.RawMessage(rule)}})
		if result, err = apply(subject, context); err != nil {
			return nil
		}
	}
	wrapped, err := json.Marshal(map[string]any{"===": []any{subject, result}})
	if err != nil {
		return nil
	}
	return wrapped
}

func stable(rule, context []byte) any {
	first := outcome(rule, context)
	for range repeats {
		if next := outcome(rule, context); next != first {
			fmt.Fprintf(os.Stderr, "unstable: %s %s: %v and %v\n", rule, context, first, next)
			return "unstable"
		}
	}
	return first
}

func version() string {
	info, ok := debug.ReadBuildInfo()
	if ok {
		for _, dep := range info.Deps {
			// a directory replacement is golden drift with the fetched tree, under a version that names its commit
			if dep.Path == semaphorePath && (dep.Replace == nil || dep.Replace.Version == "(devel)") {
				return dep.Version
			}
		}
	}
	panic("the build does not name the version of " + semaphorePath)
}

func main() {
	if len(os.Args) == 3 {
		recordRows(os.Args[1], os.Args[2])

		return
	}

	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 1<<20), 1<<20)
	out := json.NewEncoder(os.Stdout)
	out.SetEscapeHTML(false)
	if err := out.Encode(source{Semaphore: version()}); err != nil {
		panic(err)
	}
	for in.Scan() {
		var c input
		if err := json.Unmarshal(in.Bytes(), &c); err != nil {
			panic(err)
		}
		if c.Semaphore != "" {
			continue
		}
		r := row{Rule: c.Rule, Context: c.Context, Want: stable(c.Rule, c.Context), Note: c.Note}
		if c.Note == "" && (r.Want == true || r.Want == false) {
			if wrapped := pin(c.Rule, c.Context); wrapped != nil {
				r.Pin, r.Pinned = wrapped, stable(wrapped, c.Context)
			}
		}
		if err := out.Encode(r); err != nil {
			panic(err)
		}
	}
	if err := in.Err(); err != nil {
		panic(err)
	}
}
