package main

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"math"
	"math/big"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"semaffore.invalid/golden/live/pyjson"
)

// candidates are the header values to try: the written text, what a reader could make of it, and fixed guesses.
func candidates(written string) []string {
	found := []string{
		written, strings.Trim(written, `"'`), realKey(), "null", "~", "Null", "NULL", "<nil>", "nil", "true", "false",
		"True", "0", "1", "123", "", "hello", "aGVsbG8=", "16", "26", "15", "1000", "1e3", "1.5", "1.50", "a/b",
		`a\/b`, `a\\/b`,
	}

	if fields := strings.Fields(written); len(fields) > 0 {
		found = append(found, fields[len(fields)-1])
	}

	found = append(found, readings(written)...)

	keys := []string{}

	for _, key := range found {
		key = strings.Trim(key, " \t")
		if sendable(key) && !slices.Contains(keys, key) {
			keys = append(keys, key)
		}
	}

	return keys
}

// sendable reports whether key is short and a header can carry it.
func sendable(key string) bool {
	bad := func(r rune) bool { return r != '\t' && (r < ' ' || r == 0x7f) }

	return utf8.RuneCountInString(key) < 200 && !strings.ContainsFunc(key, bad)
}

// readings are the texts a reader of JSON could make of written. A string with half a surrogate pair is no reading.
func readings(written string) []string {
	value := jsontext.Value(written)
	if !value.IsValid(jsontext.AllowDuplicateNames(true)) {
		return extended(written)
	}

	switch value.Kind() {
	case '"':
		var text string
		if json.Unmarshal(value, &text) != nil {
			return nil
		}

		return []string{text}
	case '0':
		return numberReadings(strings.TrimSpace(written))
	case 't':
		return []string{"true", "True", "1.0", "1", "1"}
	case 'f':
		return []string{"false", "False", "0.0", "0", "0"}
	}

	var decoded any
	if json.Unmarshal(value, &decoded, jsontext.AllowDuplicateNames(true)) != nil {
		return nil
	}

	line, err := pyjson.Marshal(decoded)
	if err != nil {
		return nil
	}

	return []string{string(line)}
}

// extended are the readings of the three numbers that some readers take and JSON has not.
func extended(written string) []string {
	switch text := strings.TrimSpace(written); text {
	case "NaN", "Infinity", "-Infinity":
		return []string{text}
	}

	return nil
}

// numberReadings are the ways a number can be written back: as JSON, plain, as a float, short and as an integer.
func numberReadings(text string) []string {
	if !strings.ContainsAny(text, ".eE") {
		whole, ok := new(big.Int).SetString(text, 10)
		if !ok {
			return nil
		}

		near, _ := new(big.Float).SetInt(whole).Float64()

		return []string{whole.String(), whole.String(), decimal(near), short(near), whole.String()}
	}

	// out of range gives an infinity, which is the reading
	number, _ := strconv.ParseFloat(text, 64)

	switch {
	case math.IsInf(number, 1):
		return []string{"Infinity"}
	case math.IsInf(number, -1):
		return []string{"-Infinity"}
	}

	out := []string{decimal(number), decimal(number), decimal(number), short(number)}

	if number == math.Trunc(number) {
		whole, _ := big.NewFloat(number).Int(nil)
		out = append(out, whole.String())
	}

	return out
}

// decimal is the shortest text of a float that keeps a point or an exponent.
func decimal(number float64) string {
	if size := math.Abs(number); size != 0 && (size < 1e-4 || size >= 1e16) {
		return strconv.FormatFloat(number, 'e', -1, 64)
	}

	text := strconv.FormatFloat(number, 'f', -1, 64)
	if !strings.Contains(text, ".") {
		text += ".0"
	}

	return text
}

// short is the float with six digits, as %g writes it.
func short(number float64) string {
	return strconv.FormatFloat(number, 'g', 6, 64)
}
