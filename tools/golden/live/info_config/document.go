package main

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"semaffore.invalid/golden/live/notshown"
	"semaffore.invalid/golden/live/pyjson"
)

// member is the value under the names of path in a document.
func member(doc jsontext.Value, path ...string) (jsontext.Value, bool) {
	for _, name := range path {
		var object map[string]jsontext.Value
		if json.Unmarshal(doc, &object) != nil {
			return nil, false
		}

		value, ok := object[name]
		if !ok {
			return nil, false
		}

		doc = value
	}

	return doc, true
}

func integer(doc jsontext.Value, path ...string) (int, error) {
	value, ok := member(doc, path...)
	if !ok {
		return 0, fmt.Errorf("the document has no %s", strings.Join(path, "."))
	}

	return strconv.Atoi(string(value))
}

// replaced is the document with the value under path replaced, its members in their order.
func replaced(doc jsontext.Value, value int, path ...string) (jsontext.Value, error) {
	if len(path) == 0 {
		return jsontext.Value(strconv.Itoa(value)), nil
	}

	var out bytes.Buffer

	in := jsontext.NewDecoder(bytes.NewReader(doc))
	enc := jsontext.NewEncoder(&out, jsontext.PreserveRawStrings(true))

	_, err := in.ReadToken()
	err = errors.Join(err, enc.WriteToken(jsontext.BeginObject))

	for err == nil && in.PeekKind() != jsontext.KindEndObject {
		var name, child jsontext.Value

		name, err = in.ReadValue()
		if err != nil {
			break
		}

		name = name.Clone()

		child, err = in.ReadValue()
		if err != nil {
			break
		}

		if string(name) == `"`+path[0]+`"` {
			child, err = replaced(child.Clone(), value, path[1:]...)
		}

		err = errors.Join(err, enc.WriteValue(name), enc.WriteValue(child))
	}

	err = errors.Join(err, enc.WriteToken(jsontext.EndObject))

	return bytes.TrimSpace(out.Bytes()), err
}

// varies reports whether the value under key differs by run or by relay.
func varies(key string, setDocument bool) bool {
	always := []string{
		"lastConfirmed", "lastSuccessfulReload", "at", "lastErrorAt", "ageSeconds", "passes", "passesSeen",
		"contentChecksum", "reason",
	}
	ofSets := []string{"checksum", "checksumHeld", "checksumListed", "size"}

	return slices.Contains(always, key) || setDocument && slices.Contains(ofSets, key)
}

func kindName(value jsontext.Value) string {
	if value.Kind() == jsontext.KindNumber && !strings.ContainsAny(string(value), ".eE") {
		return "int"
	}

	return value.Kind().String()
}

// comparable is `comparable` of info_config.rs: what differs by run or by relay is replaced by its type.
func comparable(value jsontext.Value) (any, error) {
	switch value.Kind() {
	case jsontext.KindBeginObject:
		return comparableObject(value)
	case jsontext.KindBeginArray:
		var items []jsontext.Value

		err := json.Unmarshal(value, &items)
		out := make([]any, len(items))

		for i, item := range items {
			one, itemErr := comparable(item)
			out[i], err = one, errors.Join(err, itemErr)
		}

		return out, err
	default:
		var out any

		err := json.Unmarshal(value, &out)

		return out, err
	}
}

func comparableObject(value jsontext.Value) (any, error) {
	var members map[string]jsontext.Value

	err := json.Unmarshal(value, &members)
	kind, _ := member(value, "kind")
	sets := string(kind) == `"flagSets"`
	out := map[string]any{}

	for key, child := range members {
		if varies(key, sets) {
			out[key] = kindName(child)

			continue
		}

		one, childErr := comparable(child)
		out[key], err = one, errors.Join(err, childErr)
	}

	return out, err
}

func same(a, b jsontext.Value) (bool, error) {
	left, leftErr := comparable(a)
	right, rightErr := comparable(b)

	return reflect.DeepEqual(left, right), errors.Join(leftErr, rightErr)
}

// shortFractions cuts times and ages to milliseconds: a fraction of nine digits reads as an identity or account number
// to a push scanner. comparable looks at their types only.
func shortFractions(text []byte) []byte {
	times := regexp.MustCompile(`(T\d\d:\d\d:\d\d\.\d{3})\d+`)
	ages := regexp.MustCompile(`("ageSeconds": \d+\.\d{3})\d+`)

	return ages.ReplaceAll(times.ReplaceAll(text, []byte("$1")), []byte("$1"))
}

// recording is the directory of the recorded documents and the one they are written to.
type recording struct{ recorded, out string }

func (r recording) read(name string) (jsontext.Value, error) {
	return os.ReadFile(filepath.Join(r.recorded, name+".json"))
}

// emit writes the recorded file again when got differs from it only in what changes by run, so that only a real
// difference shows. A member that this relay does not show is taken out of both.
func (r recording) emit(name string, got jsontext.Value) error {
	text, err := r.read(name)
	if err != nil {
		return err
	}

	kept, dropped, err := notshown.Drop(text)
	if err != nil {
		return fmt.Errorf("recorded %s: %w", name, err)
	}

	got, _, err = notshown.Drop(got)
	if err != nil {
		return fmt.Errorf("answer %s: %w", name, err)
	}

	unchanged, err := same(kept, got)
	if err != nil {
		return fmt.Errorf("compare %s: %w", name, err)
	}

	switch {
	case !unchanged:
		text, err = pyjson.Indented(got)
	case dropped:
		text, err = pyjson.Indented(kept)
	}

	if err != nil {
		return err
	}

	return os.WriteFile(filepath.Join(r.out, name+".json"), shortFractions(text), 0o644)
}
