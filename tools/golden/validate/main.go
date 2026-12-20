// Command validate runs semaphore's flagcheck on the flag documents of a rows file and writes what it says.
// Usage: go run main.go <rows.json> > rows-with-want.json
package main

import (
	"encoding/json"
	"errors"
	"os"

	"github.com/blackbirdworks/semaphore/flagspec/flagcheck"
)

type row struct {
	Name string `json:"name"`
	Body string `json:"body"`
	// Want is "valid", "decode" (the file does not decode) or the reason of the engine for the first flag it refuses.
	Want string `json:"want"`
	// Flag is the first flag the engine refuses.
	Flag string `json:"flag,omitempty"`
}

func main() {
	raw, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var rows []row
	if err := json.Unmarshal(raw, &rows); err != nil {
		panic(err)
	}
	for i := range rows {
		err := flagcheck.Check([]byte(rows[i].Body), "yaml")
		var checked *flagcheck.Error
		switch {
		case err == nil:
			rows[i].Want = "valid"
		case errors.As(err, &checked) && len(checked.Problems) > 0:
			rows[i].Want = checked.Problems[0].Err.Error()
			rows[i].Flag = checked.Problems[0].Flag
		default:
			rows[i].Want = "decode"
		}
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", " ")
	if err := enc.Encode(rows); err != nil {
		panic(err)
	}
}
