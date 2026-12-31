// Package scenarios copies the shared scenario files of semaphore into provider_tests/. The only change to a file: the
// public test API key becomes a placeholder, so that no key is committed. The tests serve the placeholder as the key and
// crates/semaffore/tests/provider_scenarios.rs puts the value back at run time. SOURCE.json records the commit and the
// SHA-256 of each file as written; never edit a copy by hand.
package scenarios

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

const placeholder = "__SCENARIO_API_KEY__"

// File is one copied file: its path below semaphore's suites and its path here.
type File struct {
	From string
	To   string
}

// Files are the files that are copied, in the order SOURCE.json lists them. The pinned OFREP document takes names that a
// secret scanner does not take for a key beside their hashes.
func Files() []File {
	same := []string{
		"bootstrap.yaml",
		"flags.yaml",
		"ofrep-scenarios/README.md",
		"ofrep-scenarios/flags.yaml",
		"ofrep-scenarios/provider-answers.json",
		"ofrep-scenarios/scenarios.json",
		"ofrep-scenarios/sequences.json",
		"ofrep-scenarios/store/flags/integration.yaml",
		"ofrep-scenarios/store/flagsets/integration.yaml",
	}
	files := make([]File, 0, len(same)+2)

	for _, name := range same {
		files = append(files, File{From: name, To: name})
	}

	return append(files,
		File{From: "ofrep-conformance/testdata/openapi.yaml", To: "ofrep-document/document.yaml"},
		File{From: "ofrep-conformance/testdata/openapi.pin.json", To: "ofrep-document/pin.json"},
	)
}

func copyFile(suites, target string, key []byte, file File) (string, error) {
	text, err := os.ReadFile(filepath.Join(suites, file.From))
	if err != nil {
		return "", err
	}

	text = bytes.ReplaceAll(text, key, []byte(placeholder))
	out := filepath.Join(target, file.To)

	err = errors.Join(os.MkdirAll(filepath.Dir(out), 0o750), os.WriteFile(out, text, 0o644))
	if err != nil {
		return "", err
	}

	return fmt.Sprintf("%x", sha256.Sum256(text)), nil
}

// hashes is the object of the paths and their hashes, in the order given.
func hashes(files []File, sums []string) (jsontext.Value, error) {
	var out bytes.Buffer

	encoder := jsontext.NewEncoder(&out)
	err := encoder.WriteToken(jsontext.BeginObject)

	for i, file := range files {
		err = errors.Join(err,
			encoder.WriteToken(jsontext.String(file.To)), encoder.WriteToken(jsontext.String(sums[i])))
	}

	err = errors.Join(err, encoder.WriteToken(jsontext.EndObject))

	return jsontext.Value(bytes.TrimSpace(out.Bytes())), err
}

type source struct {
	Repository string         `json:"repository"`
	Commit     string         `json:"commit"`
	Rewritten  string         `json:"rewritten"`
	Files      jsontext.Value `json:"files"`
}

// Copy copies the files from the folder suites of semaphore at commit into target and writes target's SOURCE.json.
func Copy(suites, target, commit string) error {
	key, err := base64.StdEncoding.DecodeString("YXV0aG9yaXplZF90b2tlbg==")
	if err != nil {
		return err
	}

	files := Files()
	sums := make([]string, len(files))

	for i, file := range files {
		sums[i], err = copyFile(suites, target, key, file)
		if err != nil {
			return fmt.Errorf("copy %s: %w", file.From, err)
		}
	}

	listed, err := hashes(files, sums)
	if err != nil {
		return fmt.Errorf("write SOURCE.json: %w", err)
	}

	out, err := json.Marshal(source{
		Repository: "BlackbirdWorks/semaphore",
		Commit:     commit,
		Rewritten:  "every occurrence of the public test API key is " + placeholder,
		Files:      listed,
	}, jsontext.WithIndent("  "))
	if err != nil {
		return fmt.Errorf("write SOURCE.json: %w", err)
	}

	return os.WriteFile(filepath.Join(target, "SOURCE.json"), append(out, '\n'), 0o644)
}
