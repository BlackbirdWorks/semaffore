package pyjson

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
)

// Float is the shortest text of a float that keeps a point or an exponent, as the recorded rows write one.
func Float(number float64) string {
	switch {
	case math.IsInf(number, 1):
		return "Infinity"
	case math.IsInf(number, -1):
		return "-Infinity"
	}

	if size := math.Abs(number); size != 0 && (size < 1e-4 || size >= 1e16) {
		return strconv.FormatFloat(number, 'e', -1, 64)
	}

	text := strconv.FormatFloat(number, 'f', -1, 64)
	if !strings.Contains(text, ".") {
		text += ".0"
	}

	return text
}

// Numbers is value with each number as the recorded rows write it: an integer as it stands, a float as Float, and -0,
// which the relay writes for the float -0.0, as -0.0. Members keep their order.
func Numbers(value jsontext.Value) (jsontext.Value, error) {
	var out bytes.Buffer

	in := jsontext.NewDecoder(bytes.NewReader(value))
	enc := jsontext.NewEncoder(&out, jsontext.PreserveRawStrings(true))

	for {
		token, err := in.ReadToken()
		if errors.Is(err, io.EOF) {
			return bytes.TrimSuffix(out.Bytes(), []byte("\n")), nil
		}

		if err != nil {
			return nil, fmt.Errorf("read a value: %w", err)
		}

		if token.Kind() == jsontext.KindNumber {
			err = enc.WriteValue(number(token.String()))
		} else {
			err = enc.WriteToken(token)
		}

		if err != nil {
			return nil, fmt.Errorf("write a value: %w", err)
		}
	}
}

func number(text string) jsontext.Value {
	if text == "-0" {
		return jsontext.Value("-0.0")
	}

	if !strings.ContainsAny(text, ".eE") {
		return jsontext.Value(text)
	}

	// out of range gives an infinity, which JSON cannot hold: the text stays
	parsed, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return jsontext.Value(text)
	}

	return jsontext.Value(Float(parsed))
}
