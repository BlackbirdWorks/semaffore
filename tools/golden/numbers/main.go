// Command numbers records how semaphore compares the numbers of a context with number literals: each query of a table
// against each context, read as the relay reads a request body (jsonkit, then whole numbers become ints). Usage:
//
//	cd <semaphore> && GOWORK=off go run <semaffore>/tools/golden/numbers/main.go \
//	    > <semaffore>/crates/semaffore-rules/tests/go_number_rows.json
package main

import (
	"encoding/json"
	"os"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/rules/parser"
)

// values are context values as JSON text. Integers written without a fraction stay within 2^53: beyond that the relay
// rounds them while it reads the request, which is not a matter of the rules.
var values = []string{
	"5", "5.0", "5.5", "4.5", "-5", "-5.0", "-5.5", "0", "0.0", "-0.0", "0.5", "-0.5", "1e30", "-1e30", "1e308",
	"9007199254740992", "9007199254740992.0", "-9007199254740992", "9007199254740994.0",
	"9223372036854774784.0", "9223372036854775808.0", "-9223372036854775808.0", "-9223372036854777856.0",
	"18446744073709551616.0", `"5"`, `"5.5"`, `""`, "true", "null",
}

var literals = []string{
	"5", "-5", "0", "-0", "5.0", "5.5", "-0.0", "9007199254740992", "9007199254740993", "9223372036854775807",
	"-9223372036854775808",
}

var operators = []string{"eq", "ne", "lt", "le", "gt", "ge"}

// more are the forms that a comparison can hide in: a negation tells an error from false, a list, and chains of one
// attribute.
var more = []string{
	"not (x eq 5)", "not (x gt 5)", "x in [5,6]", "x in [0,5]", "x in [5.0,5.5]", "not (x in [5,6])",
	"x eq 5 or x eq 6", "x ne 5 and x ne 6", "x gt 5 and x lt 6", "x ge 5 and x le 5",
}

type row struct {
	Query   string          `json:"query"`
	Context json.RawMessage `json:"context"`
	Want    any             `json:"want"`
}

func main() {
	queries := more
	for _, op := range operators {
		for _, lit := range literals {
			queries = append(queries, "x "+op+" "+lit)
		}
	}
	contexts := []string{"{}"}
	for _, v := range values {
		contexts = append(contexts, `{"x":`+v+`}`)
	}
	out := json.NewEncoder(os.Stdout)
	out.SetEscapeHTML(false)
	for _, query := range queries {
		evaluator, err := parser.NewEvaluator(query)
		for _, text := range contexts {
			r := row{Query: query, Context: json.RawMessage(text), Want: "invalid"}
			if err == nil {
				var attributes map[string]any
				if readErr := jsonkit.Unmarshal([]byte(text), &attributes); readErr != nil {
					panic(readErr)
				}
				ctx := evalcore.ConvertEvaluationCtxFromRequest("user", attributes)
				got, evalErr := evaluator.Process(ctx.GetCustom())
				r.Want = got
				if evalErr != nil {
					r.Want = "error"
				}
			}
			if encodeErr := out.Encode(r); encodeErr != nil {
				panic(encodeErr)
			}
		}
	}
}
