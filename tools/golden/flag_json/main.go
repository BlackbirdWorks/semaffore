// Command flag_json reads a flag file as the semaphore relay does and prints, for each flag, the JSON that semaphore
// makes its change hashes and flag configuration from.
//
//	go run . <flags.yaml>             one row for each flag
//	go run . documents <cases.jsonl>  each {name, yaml} line again with the flags of its document, or "refused"
package main

import (
	"bufio"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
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

type document struct {
	Name    string            `json:"name"`
	YAML    string            `json:"yaml"`
	Refused bool              `json:"refused,omitempty"`
	Flags   map[string]string `json:"flags,omitempty"`
}

func read(data []byte) (map[string]string, error) {
	flags, err := dto.ConvertToFlagStruct(data, "yaml")
	if err != nil {
		return nil, err
	}

	out := make(map[string]string, len(flags))

	for key, def := range flags {
		converted := def.Convert()

		text, err := jsonv2.Marshal(&converted, jsonkit.Wire())
		if err != nil {
			return nil, fmt.Errorf("%s: %w", key, err)
		}

		out[key] = string(text)
	}

	return out, nil
}

func documents(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	out := json.NewEncoder(os.Stdout)
	out.SetEscapeHTML(false)

	lines := bufio.NewScanner(file)
	for lines.Scan() {
		var doc document
		if err := json.Unmarshal(lines.Bytes(), &doc); err != nil {
			return err
		}

		doc.Flags, err = read([]byte(doc.YAML))
		doc.Refused = err != nil

		if err := out.Encode(doc); err != nil {
			return err
		}
	}

	return lines.Err()
}

func single(path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}

	flags, err := read(data)
	if err != nil {
		return err
	}

	out := json.NewEncoder(os.Stdout)

	for _, key := range slices.Sorted(maps.Keys(flags)) {
		if err := out.Encode(row{Key: key, JSON: flags[key]}); err != nil {
			return err
		}
	}

	return nil
}

func main() {
	var err error
	if len(os.Args) == 3 && os.Args[1] == "documents" {
		err = documents(os.Args[2])
	} else {
		err = single(os.Args[1])
	}

	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
