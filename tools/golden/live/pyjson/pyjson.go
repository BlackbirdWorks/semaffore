// Package pyjson writes JSON in the one-line layout of the recorded rows: a space after every colon and comma, and
// every character outside printable ASCII escaped. The recorded files were first written in this layout, and keeping it
// means that a row changes only when an answer does.
package pyjson

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"unicode/utf16"
	"unicode/utf8"
)

// Marshal is value as one line of JSON, without the line break. A jsontext.Value inside it keeps its number texts.
func Marshal(value any) ([]byte, error) {
	line, err := json.Marshal(value, jsontext.SpaceAfterColon(true), jsontext.SpaceAfterComma(true),
		json.Deterministic(true))
	if err != nil {
		return nil, fmt.Errorf("write a row: %w", err)
	}

	return escape(line), nil
}

// escape turns DEL and everything above ASCII into \u escapes. In valid JSON such a byte is only found in a string.
func escape(line []byte) []byte {
	var out bytes.Buffer

	for len(line) > 0 {
		r, size := utf8.DecodeRune(line)

		switch {
		case r < 0x7f:
			out.Write(line[:size])
		case r > 0xffff:
			high, low := utf16.EncodeRune(r)
			fmt.Fprintf(&out, `\u%04x\u%04x`, high, low)
		default:
			fmt.Fprintf(&out, `\u%04x`, r)
		}

		line = line[size:]
	}

	return out.Bytes()
}

// Indented is a document over several lines, two spaces a level, with its line break.
func Indented(value jsontext.Value) ([]byte, error) {
	out, err := Numbers(value)
	if err != nil {
		return nil, err
	}

	err = out.Indent(jsontext.WithIndent("  "))
	if err != nil {
		return nil, fmt.Errorf("lay out a document: %w", err)
	}

	return append(escape(out), '\n'), nil
}
