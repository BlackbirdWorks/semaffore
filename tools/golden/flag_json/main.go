// Command flag_json reads a flag file as the semaphore relay does and prints, for each flag, the JSON that semaphore
// makes its change hashes and flag configuration from. Usage: go run . <flags.yaml> (rows go to stdout).
package main

import (
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"maps"
	"os"
	"slices"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

type row struct {
	Key  string `json:"key"`
	JSON string `json:"json"`
}

func main() {
	data, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}

	flags, err := dto.ConvertToFlagStruct(data, "yaml")
	if err != nil {
		panic(err)
	}

	out := json.NewEncoder(os.Stdout)

	for _, key := range slices.Sorted(maps.Keys(flags)) {
		def := flags[key]
		converted := def.Convert()

		text, err := jsonv2.Marshal(&converted, jsonkit.Wire())
		if err != nil {
			panic(key + ": " + err.Error())
		}

		if err := out.Encode(row{Key: key, JSON: string(text)}); err != nil {
			panic(err)
		}
	}
}
