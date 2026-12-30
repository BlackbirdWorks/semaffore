package main

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"semaffore.invalid/golden/live/pyjson"
)

// row is a recorded row whose answer can be written again.
type row interface {
	// text is the flag file of the row.
	text() string
	// answer takes what the relay said of the flag set at position i of its relay.
	answer(said result, i int) error
}

// fileRow is a row of flag_file_rows.jsonl.
type fileRow struct {
	YAML  string         `json:"yaml"`
	Class string         `json:"class"`
	Want  jsontext.Value `json:"want"`
}

// variationRow is a row of variation_rows.jsonl: yaml is the text of one variation.
type variationRow struct {
	fileRow
}

// faultRow is a row of flag_file_faults.jsonl.
type faultRow struct {
	Name  string         `json:"name"`
	Input string         `json:"input"`
	Go    jsontext.Value `json:"go"`
}

type rowFile struct {
	name  string
	new   func() row
	batch int // 0: all rows of the file go to one relay
}

func files() []rowFile {
	return []rowFile{
		{name: "flag_file_rows.jsonl", new: func() row { return &fileRow{} }},
		{name: "variation_rows.jsonl", new: func() row { return &variationRow{} }},
		{name: "flag_file_faults.jsonl", new: func() row { return &faultRow{} }, batch: listed},
	}
}

func (f rowFile) read(lines []string) ([]row, []string, error) {
	rows := make([]row, len(lines))
	texts := make([]string, len(lines))

	for i, line := range lines {
		rows[i] = f.new()

		err := json.Unmarshal([]byte(line), rows[i], json.RejectUnknownMembers(true))
		if err != nil {
			return nil, nil, err
		}

		texts[i] = rows[i].text()
	}

	return rows, texts, nil
}

func (r *fileRow) text() string { return r.YAML }

func (r *fileRow) answer(said result, _ int) error {
	if said.flags == nil {
		r.Want = jsontext.Value(`"refuse"`)

		return nil
	}

	var out bytes.Buffer

	enc := jsontext.NewEncoder(&out)
	errs := []error{enc.WriteToken(jsontext.BeginObject), enc.WriteToken(jsontext.String("flags")),
		enc.WriteToken(jsontext.BeginObject)}

	for _, flag := range said.flags.Flags {
		if flag.Value != nil {
			errs = append(errs, enc.WriteToken(jsontext.String(flag.Key)), enc.WriteValue(flag.Value))
		}
	}

	errs = append(errs, enc.WriteToken(jsontext.EndObject), enc.WriteToken(jsontext.EndObject))
	r.Want = bytes.TrimSpace(out.Bytes())

	return errors.Join(errs...)
}

func (r *variationRow) text() string { return fmt.Sprintf(variation, r.YAML) }

func (r *variationRow) answer(said result, i int) error {
	if said.flags == nil {
		return r.fileRow.answer(said, i)
	}

	for _, flag := range said.flags.Flags {
		if flag.Key == "f" && flag.Value != nil {
			r.Want = jsontext.Value(`{"value":` + string(flag.Value) + `}`)

			return nil
		}
	}

	return fmt.Errorf("row %d: the relay served no value of f", i)
}

func (r *faultRow) text() string { return r.Input }

func (r *faultRow) answer(said result, i int) error {
	var (
		word *string
		err  error
	)

	switch {
	case said.flags != nil:
		served := "served"
		word = &served
	case said.reason != nil:
		reason := fault(*said.reason, i)
		word = &reason
	}

	r.Go, err = json.Marshal(word)

	return err
}

// fault is the reason of the refused set s<i>, in the form of flag_file_faults.jsonl.
func fault(reason string, i int) string {
	reason = strings.TrimPrefix(reason, fmt.Sprintf("flags control/f%d.yaml: ", i))

	found := regexp.MustCompile(`first problem: invalid-value, in flags "([^"]*)"`).FindStringSubmatch(reason)
	if found != nil {
		return "invalid-value:" + found[1]
	}

	return strings.TrimPrefix(reason, "the object is not a valid document: ")
}

// sorted is a row with its members in order, to tell whether two rows say the same.
func sorted(line []byte) (string, error) {
	value, err := pyjson.Numbers(line)
	if err != nil {
		return "", err
	}

	err = value.Canonicalize(jsontext.CanonicalizeRawInts(false), jsontext.CanonicalizeRawFloats(false))

	return string(value), err
}

// answered is the file again. A row with the same answer keeps its bytes, so that only a real difference shows.
func answered(lines []string, rows []row, results []result) ([]byte, error) {
	var out bytes.Buffer

	// the listed results of a batch are numbered from the start of its relay
	for i, line := range lines {
		position := i
		if _, ok := rows[i].(*faultRow); ok {
			position = i % listed
		}

		err := rows[i].answer(results[i], position)
		if err != nil {
			return nil, err
		}

		written, err := pyjson.Marshal(rows[i])
		if err != nil {
			return nil, err
		}

		written, err = pyjson.Numbers(written)
		if err != nil {
			return nil, err
		}

		was, wasErr := sorted([]byte(line))
		is, isErr := sorted(written)

		if err = errors.Join(wasErr, isErr); err != nil {
			return nil, err
		}

		if was == is {
			out.WriteString(line)
		} else {
			// Numbers writes compact JSON: lay the row out again
			written, err = pyjson.Marshal(jsontext.Value(written))
			if err != nil {
				return nil, err
			}

			out.Write(written)
		}

		out.WriteByte('\n')
	}

	return out.Bytes(), nil
}
