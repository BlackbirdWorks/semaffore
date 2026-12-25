package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/rules/parser"
)

// queryRow is a row of go_evaluate_rows.json and jsonlogic_rows.json: the name, the query and the context are the
// input, want is what semaphore answers.
type queryRow struct {
	Name    string          `json:"name"`
	Query   string          `json:"query"`
	Context json.RawMessage `json:"context"`
	Want    any             `json:"want"`
}

// answer is true, false or "error": the query read as semaphore reads it, a JSON Logic rule or its own language.
func answer(query string, context []byte) any {
	if evalcore.IsJSONObject(query) {
		got := outcome([]byte(query), context)
		if got == "invalid" {
			return "error"
		}

		return got
	}

	evaluator, err := parser.NewEvaluator(query)
	if err != nil {
		return "error"
	}

	var attributes map[string]any
	if err = json.Unmarshal(context, &attributes); err != nil {
		panic(err)
	}

	got, err := evaluator.Process(attributes)
	if err != nil {
		return "error"
	}

	return got
}

// recordRows writes the rows of the file again, with the answers of this version of semaphore.
func recordRows(path, indent string) {
	text, err := os.ReadFile(path)
	if err != nil {
		panic(err)
	}

	var rows []queryRow
	if err = json.Unmarshal(text, &rows); err != nil {
		panic(err)
	}

	for i := range rows {
		rows[i].Want = answer(rows[i].Query, rows[i].Context)
	}

	// one value to a line also with an empty indent, which the encoder would write as one line
	var compact, out bytes.Buffer

	enc := json.NewEncoder(&compact)
	enc.SetEscapeHTML(false)

	if err = enc.Encode(rows); err != nil {
		panic(err)
	}

	if err = json.Indent(&out, compact.Bytes(), "", indent); err != nil {
		panic(err)
	}

	fmt.Print(out.String())
}
