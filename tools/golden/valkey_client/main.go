// Command valkey_client records what semaphore does with the client block of a Valkey connection: the rows of
// crates/semaffore-config/tests/connection/valkey_client_golden.rs. Run it inside the semaphore tree with the
// commit of that tree as its argument (tools/golden/golden.yaml).
//
// The fields come from valkey.ClientOption by reflection, so a field that a library upgrade adds, renames or retypes
// shows in the rows. Every verdict is semaphore's own: the block is read by bootstrap.Parse and checked by
// valkeydial.CheckClient. The first line names the semaphore version the rows came from.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"reflect"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
)

// maxDepth is past the nesting of the option structs, and ends a struct that holds itself.
const maxDepth = 4

type row struct {
	Client    string `json:"client,omitempty"`
	ClientB64 []byte `json:"clientB64,omitempty"`
	Go        string `json:"go"`
}

// newRow holds a block that names a password as base64, so that no file of the tree writes a value beside that name.
func newRow(client, said string) row {
	if strings.Contains(strings.ToLower(client), "pass") {
		return row{ClientB64: []byte(client), Go: said}
	}

	return row{Client: client, Go: said}
}

// verdict is what semaphore says of a connection with this client block: nothing when it accepts it.
func verdict(client string) string {
	doc := "version: 2\nconnections:\n  v: {type: valkey, addresses: ['h:1'], client: " + client +
		"}\n  f: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: f, prefix: src/}\n"

	cfg, err := bootstrap.Parse([]byte(doc), nil, bootstrap.LoadOptions{
		LookupEnv: func(string) (string, bool) { return "", false },
		ReadFile:  func(string) ([]byte, error) { return nil, os.ErrNotExist },
	})
	if err != nil {
		return "bootstrap: " + err.Error()
	}

	conn := cfg.Connections["v"].Valkey
	if err := valkeydial.CheckClient(conn); err != nil {
		return err.Error()
	}

	return ""
}

// lowerCamel is the second spelling that optyaml takes; a row that says the name is unknown ends the run.
func lowerCamel(name string) string {
	runes := []rune(name)
	end := 0

	for end < len(runes) && unicode.IsUpper(runes[end]) {
		end++
	}

	if end > 1 && end < len(runes) && unicode.IsLower(runes[end]) {
		end--
	}

	for i := range end {
		runes[i] = unicode.ToLower(runes[i])
	}

	return string(runes)
}

// values are written in YAML, one of every shape a key can be given.
var values = []string{
	"null", "true", "0", "1", "-1", "1.5", "18446744073709551615", "word", "'1'", "'true'", "0s", "5s", "-5s",
	"[]", "[a]", "[1]", "[null]", "{}",
}

// atBounds are the values on both sides of each end of the range of a field.
func atBounds(t reflect.Type, path string) []string {
	bound, ok := valkeydial.ClientPolicy().Bounds[path]
	if !ok {
		return nil
	}

	var out []string

	for _, n := range []int64{bound.Min - 1, bound.Min, bound.Max, bound.Max + 1} {
		if t == reflect.TypeFor[time.Duration]() {
			out = append(out, time.Duration(n).String())
		} else {
			out = append(out, fmt.Sprint(n))
		}
	}

	return out
}

type recorder struct{ rows []row }

func (r *recorder) add(client string) string {
	said := verdict(client)
	r.rows = append(r.rows, newRow(client, said))

	return said
}

// walk records every field of t. open and shut are what surrounds a key of this struct in the block.
func (r *recorder) walk(t reflect.Type, goPath, open, shut string, depth int) {
	for field := range t.Fields() {
		if !field.IsExported() {
			continue
		}

		path := strings.TrimPrefix(goPath+"."+field.Name, ".")
		camel := lowerCamel(field.Name)
		block := func(key, value string) string { return open + key + ": " + value + shut }

		for _, value := range slices.Concat(values, atBounds(field.Type, path)) {
			if said := r.add(block(camel, value)); strings.Contains(said, camel+": invalid client setting: unknown key") {
				panic("optyaml spells the field " + path + " in another way than " + camel)
			}
		}

		if field.Name != camel {
			r.add(block(field.Name, "word"))
			r.add(block(field.Name, "{}"))
			r.add(open + camel + ": null, " + field.Name + ": null" + shut)
		}

		// a name one letter off, and a name in capitals
		r.add(block(camel+"z", "1"))
		r.add(block(strings.ToUpper(camel)+"_", "1"))

		inner := field.Type
		if inner.Kind() == reflect.Pointer {
			inner = inner.Elem()
		}

		if inner.Kind() == reflect.Struct && depth < maxDepth && verdict(block(camel, "{}")) == "" {
			r.walk(inner, path, open+camel+": {", "}"+shut, depth+1)
		}
	}
}

func main() {
	var out recorder

	out.add("{}")
	out.add("{1: a}")
	out.add("{dialer: {1: a}}")
	out.walk(reflect.TypeFor[valkey.ClientOption](), "", "{", "}", 0)

	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)

	if err := enc.Encode(map[string]string{"semaphore": os.Args[1]}); err != nil {
		panic(err)
	}

	for _, one := range out.rows {
		if err := enc.Encode(one); err != nil {
			panic(err)
		}
	}
}
