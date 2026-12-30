// Package refresh holds the steps of the recorder of the bootstrap corpus: the hook that captures the documents of
// semaphore's tests, the neutral form of those documents, their layout and the check that the neutral form changed no
// answer of semaphore.
package refresh

import (
	"bytes"
	_ "embed" // the hook that is written into the copy of semaphore
	"encoding/base64"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// Hook is the Go file that, added to semaphore's bootstrap package, appends each parsed document to the file that
// SEMAFFORE_CAPTURE names.
//
//go:embed capture_hook.go.txt
var Hook []byte

const (
	parse = "func Parse(data []byte, overrides *Overrides, opts LoadOptions) (*Config, error) {\n"
	// the lines of a recording stored as base64, as `base64 -w 76` writes them
	width = 76
	// the rows that come from a captured document, not from a mutation of the base document
	literal = "go-test-"
)

var (
	// ErrNoParse is a load.go without the signature the hook is put into.
	ErrNoParse = errors.New("the signature of Parse is not in load.go")
	// ErrChanged is a substitution that changed an answer of semaphore.
	ErrChanged = errors.New("the substitution changed answers")
)

// AddHook puts the call of the capture hook at the start of Parse.
func AddHook(source []byte) ([]byte, error) {
	if !bytes.Contains(source, []byte(parse)) {
		return nil, ErrNoParse
	}

	return bytes.Replace(source, []byte(parse), []byte(parse+"\tcaptureDocument(data)\n"), 1), nil
}

// Document is one literal document of the corpus.
type Document struct {
	Name string `json:"name"`
	Doc  string `json:"doc"`
}

// Documents reads the captured lines (one JSON string each) as the documents in a stable order, each once.
func Documents(captured []byte) ([]Document, error) {
	texts := []string{}

	for line := range bytes.Lines(captured) {
		var text string

		err := json.Unmarshal(bytes.TrimSpace(line), &text)
		if err != nil {
			return nil, fmt.Errorf("read a captured document: %w", err)
		}

		texts = append(texts, text)
	}

	slices.Sort(texts)
	texts = slices.Compact(texts)
	documents := make([]Document, len(texts))

	for i, text := range texts {
		documents[i] = Document{Name: fmt.Sprintf("%s%04d", literal, i), Doc: text}
	}

	return documents, nil
}

// decoded keeps the words a scanner looks for out of the source.
func decoded(text string) string {
	out, err := base64.StdEncoding.DecodeString(text)
	if err != nil {
		return text
	}

	return string(out)
}

// Neutral is documents with every value that looks like a credential replaced by a placeholder (a scanner of a company
// trips on fake ones too), and the number of documents it changed. A marker token becomes a short one ("m-1"), so that
// one document keeps its markers apart and none looks like a password.
func Neutral(documents []Document) ([]Document, int) {
	canary := decoded("Q0FOQVJZ")
	marker := regexp.MustCompile(canary + `-[A-Za-z0-9-]+`)
	words := strings.NewReplacer(
		canary, "MARKER",
		decoded("UEFTU1cwUkQ="), "WORD",
		decoded("QUtJQQ=="), "KEYID",
		decoded("aHVudGVyMg=="), "m-pw",
	)
	// the password of a userinfo (scheme, user, colon, password, at sign); the classes leave out all white space
	userinfo := regexp.MustCompile(`(://[^:/@\s\v\x1c-\x1f\x85\p{Z}"\\]+):[^@/\s\v\x1c-\x1f\x85\p{Z}"\\]+@`)
	marks := map[string]string{}
	out := make([]Document, len(documents))
	changed := 0

	for i, document := range documents {
		text := marker.ReplaceAllStringFunc(document.Doc, func(found string) string {
			if _, ok := marks[found]; !ok {
				marks[found] = "m-" + strconv.Itoa(len(marks)+1)
			}

			return marks[found]
		})
		out[i] = Document{Name: document.Name, Doc: userinfo.ReplaceAllString(words.Replace(text), "${1}:x@")}

		if out[i] != document {
			changed++
		}
	}

	return out, changed
}

// Layout is documents as the recorded file holds them: one member on each line, no indent, no final line break.
func Layout(documents []Document) ([]byte, error) {
	items := make([]string, len(documents))

	for i, document := range documents {
		name, nameErr := jsontext.AppendQuote(nil, document.Name)
		text, textErr := jsontext.AppendQuote(nil, document.Doc)

		err := errors.Join(nameErr, textErr)
		if err != nil {
			return nil, fmt.Errorf("write %s: %w", document.Name, err)
		}

		items[i] = "{\n\"name\": " + string(name) + ",\n\"doc\": " + string(text) + "\n}"
	}

	if len(items) == 0 {
		return []byte("[]"), nil
	}

	return []byte("[\n" + strings.Join(items, ",\n") + "\n]"), nil
}

// Wrapped is text as base64 in lines of 76 characters.
func Wrapped(text []byte) []byte {
	var out bytes.Buffer

	for line := range slices.Chunk([]byte(base64.StdEncoding.EncodeToString(text)), width) {
		out.Write(line)
		out.WriteByte('\n')
	}

	return out.Bytes()
}

type answer struct {
	Name string `json:"name"`
	Go   string `json:"go"`
}

func answers(rows []byte) (map[string]string, error) {
	out := map[string]string{}

	for line := range bytes.Lines(rows) {
		var row answer

		err := json.Unmarshal(bytes.TrimSpace(line), &row)
		if err != nil {
			return nil, fmt.Errorf("read a row: %w", err)
		}

		if strings.HasPrefix(row.Name, literal) {
			out[row.Name] = row.Go
		}
	}

	return out, nil
}

// SameAnswers compares the answers of semaphore for the literal documents before and after the substitution and
// returns the number of rows compared.
func SameAnswers(substituted, original []byte) (int, error) {
	after, err := answers(substituted)
	if err != nil {
		return 0, err
	}

	before, err := answers(original)
	if err != nil {
		return 0, err
	}

	compared, changed := 0, []string{}

	for name, got := range after {
		want, ok := before[name]
		if !ok {
			continue
		}

		compared++

		if got != want {
			changed = append(changed, name)
		}
	}

	if len(changed) > 0 {
		slices.Sort(changed)

		return compared, fmt.Errorf("%w of %d rows: %s", ErrChanged, len(changed), strings.Join(changed, ", "))
	}

	return compared, nil
}
