// Command segment_ids records the key that semaphore's resolver.KeyWithin gives to an id: the rows of
// crates/semaffore/tests/app/segment_normalize.rs. Run it from this directory: go run . <output directory>
//
// ids.jsonl holds named rows. code_points.jsonl holds, under trimLower, every Unicode code point taken as an id whose
// key is not the code point itself (lower-cased, or trimmed away); the test takes every other one as unchanged. The
// first line of each file names the semaphore version the rows came from.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

const semaphorePath = "github.com/blackbirdworks/semaphore"

type source struct {
	Semaphore string `json:"semaphore"`
}

type row struct {
	ID         string  `json:"id"`
	Normalize  string  `json:"normalize"`
	MaxIDBytes int     `json:"maxIdBytes,omitempty"` // omitted: the default of the bootstrap file
	Key        *string `json:"key,omitempty"`
	Refused    string  `json:"refused,omitempty"`
}

type codePoint struct {
	C   rune   `json:"c"`
	Key string `json:"key"`
}

func record(norm resolver.Normalization, id string, limit int) row {
	effective := limit
	if effective == 0 {
		effective = resolver.DefaultMaxIDBytes
	}

	out := row{ID: id, Normalize: string(norm), MaxIDBytes: limit}
	key, ok, tooLong := resolver.KeyWithin(norm, id, effective)

	switch {
	case tooLong:
		out.Refused = "tooLong"
	case !ok || key == "" && id != "": // the resolver asks no store for such an id
		out.Refused = "empty"
	default:
		out.Key = &key
	}

	return out
}

func named() []any {
	ids := []string{
		"", " ", " \t\n\v\f\r ", "Ada", "  Ada  ", "ada", "a b", "ΟΔΟΣ", "Σ", "ΣΣ ", "İ", "İstanbul", "K", "\u212a",
		"\u212bNGSTR\u00d6M", "\u0085Ada\u0085", "\u00a0Ada\u00a0", "\u200bAda\u200b", "\u200b", "\u180eAda",
		"\u2028Ada\u3000", "\ufeffAda", "\x00Ada", "\x1cAda\x1f", "\ufffd",
	}
	lengths := []string{
		"abc", "abcd", "abcde", "ABCD", "ABCDE", " abcd ", " ABCDE ", "\u00a0abcd\u00a0", "İİİİ", "İİİİİ",
		strings.Repeat("\u212a", 4), strings.Repeat("\u212a", 5), "Ⱥ", "ȺȺ", strings.Repeat(" ", 40) + "ab",
		strings.Repeat("\u212a", 12), strings.Repeat("\u212a", 13),
	}

	var rows []any

	for _, norm := range []resolver.Normalization{resolver.NormalizeNone, resolver.NormalizeTrimLower} {
		for _, id := range ids {
			rows = append(rows, record(norm, id, 0))
		}

		for _, id := range lengths {
			rows = append(rows, record(norm, id, 4))
		}

		for _, n := range []int{511, 512, 513} {
			rows = append(rows,
				record(norm, strings.Repeat("a", n), 0),
				record(norm, " "+strings.Repeat("A", n)+" ", 0),
				record(norm, strings.Repeat("\u212a", n), 0),
			)
		}
	}

	return rows
}

func codePoints() []any {
	var rows []any

	for c := rune(0); c <= utf8.MaxRune; c++ {
		if !utf8.ValidRune(c) {
			continue
		}

		key, ok := resolver.NormalizeID(resolver.NormalizeTrimLower, string(c))
		if ok && key != string(c) {
			rows = append(rows, codePoint{C: c, Key: key})
		}
	}

	return rows
}

func version() (string, error) {
	info, ok := debug.ReadBuildInfo()
	if ok {
		for _, dep := range info.Deps {
			// a directory replacement is golden drift with the fetched tree, under a version that names its commit
			if dep.Path == semaphorePath && (dep.Replace == nil || dep.Replace.Version == "(devel)") {
				return dep.Version, nil
			}
		}
	}

	return "", fmt.Errorf("the build does not name the version of %s", semaphorePath)
}

func write(path, semaphore string, rows []any) error {
	var out bytes.Buffer

	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)

	for _, value := range append([]any{source{Semaphore: semaphore}}, rows...) {
		err := enc.Encode(value)
		if err != nil {
			return err
		}
	}

	return os.WriteFile(path, out.Bytes(), 0o644)
}

func run(dir string) error {
	semaphore, err := version()
	if err != nil {
		return err
	}

	err = write(filepath.Join(dir, "ids.jsonl"), semaphore, named())
	if err != nil {
		return err
	}

	return write(filepath.Join(dir, "code_points.jsonl"), semaphore, codePoints())
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: go run . <output directory>")
		os.Exit(2)
	}

	err := run(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
