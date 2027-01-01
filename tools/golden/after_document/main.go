// What the readers of semaphore say of files with something behind the first document: the rows of
// crates/semaffore-config/tests/fixtures/golden/after_document_rows.jsonl, answered again.
//
// usage (inside the semaphore tree): go run ./zz_golden/after_document <recorded rows>
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

type row struct {
	Reader string `json:"reader"`
	Name   string `json:"name"`
	Text   string `json:"text"`
	Accept bool   `json:"accept"`
}

func accepts(reader string, text []byte) (bool, error) {
	var err error

	switch reader {
	case "set":
		_, err = flagsource.DecodeSetFile(text)
	case "flag":
		if _, err = flagspec.ParseFlagsTree(text); err == nil {
			_, _, err = flagspec.UnmarshalFlags(text, "yaml")
		}
	case "seg":
		_, _, err = flagspec.UnmarshalSegments(text)
	case "boot":
		_, err = bootstrap.Parse(text, nil, bootstrap.LoadOptions{})
	default:
		return false, fmt.Errorf("unknown reader %q", reader)
	}

	return err == nil, nil
}

func record(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()

	lines := bufio.NewScanner(file)
	lines.Buffer(nil, 1<<24)

	for lines.Scan() {
		var r row

		err = json.Unmarshal(lines.Bytes(), &r)
		if err != nil {
			return err
		}

		accept, err := accepts(r.Reader, []byte(r.Text))
		if err != nil {
			return err
		}

		// a row with the same answer keeps its bytes, so that only a real difference shows
		line := lines.Bytes()
		if accept != r.Accept {
			r.Accept = accept

			line, err = json.Marshal(r)
			if err != nil {
				return err
			}
		}

		fmt.Println(string(line))
	}

	return lines.Err()
}

func main() {
	err := record(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
