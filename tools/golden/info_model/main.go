// Command info_model prints the property names of ConfigInfo and FlagSourceInfo, the models of /info in semaphore's
// openapi.json. Usage: go run . <openapi.json>
package main

import (
	"encoding/json"
	"maps"
	"os"
	"slices"
)

func main() {
	text, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}

	var document struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]any `json:"properties"`
			} `json:"schemas"`
		} `json:"components"`
	}
	if err = json.Unmarshal(text, &document); err != nil {
		panic(err)
	}

	model := map[string][]string{}

	for _, name := range []string{"ConfigInfo", "FlagSourceInfo"} {
		keys := slices.Sorted(maps.Keys(document.Components.Schemas[name].Properties))
		if len(keys) == 0 {
			panic("openapi.json has no properties of " + name)
		}

		model[name] = keys
	}

	out := json.NewEncoder(os.Stdout)
	out.SetIndent("", "  ")

	if err = out.Encode(model); err != nil {
		panic(err)
	}
}
