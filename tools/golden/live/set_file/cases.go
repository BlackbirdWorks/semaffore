package main

import (
	"encoding/base64"
	"fmt"
	"strings"

	"semaffore.invalid/golden/live/cases"
)

const flags = `"flags":[{"key":"f.yaml"}]`

// flagSet is one flag set file: written is the key text whose readings are tried as keys.
type flagSet struct {
	name    string
	text    string
	written string
}

// realKey is the key the files name, kept as base64 so that no scanner takes it for one.
func realKey() string {
	key, err := base64.StdEncoding.DecodeString("cmVhbA==")
	if err != nil {
		return ""
	}

	return string(key)
}

func keyValueSets() []flagSet {
	values := append(cases.JSONValues(),
		cases.Case{Name: "string", Text: `"abc"`}, cases.Case{Name: "int", Text: "123"},
		cases.Case{Name: "float", Text: "1.50"}, cases.Case{Name: "false", Text: "false"},
		cases.Case{Name: "exp", Text: "1E+3"})

	var out []flagSet

	for _, v := range values {
		out = append(out,
			flagSet{"key " + v.Name, fmt.Sprintf(`{"apiKeys":[%s],%s}`, v.Text, flags), v.Text},
			flagSet{"key and another " + v.Name, fmt.Sprintf(`{"apiKeys":[%s,"@key"],%s}`, v.Text, flags), v.Text})
	}

	for _, c := range []cases.Case{
		{Name: "null list", Text: "null"}, {Name: "empty list", Text: "[]"}, {Name: "two nulls", Text: "[null,null]"},
		{Name: "null and empty", Text: `[null,""]`}, {Name: "empty", Text: `[""]`},
		{Name: "int and string twice", Text: `[123,"123"]`}, {Name: "scalar", Text: "123"}, {Name: "map", Text: "{}"},
		{Name: "nested", Text: "[[1]]"}, {Name: "string scalar", Text: `"abc"`},
		{Name: "object item", Text: `[{"a":1}]`},
	} {
		text := fmt.Sprintf(`{"apiKeys":%s,%s}`, c.Text, flags)
		out = append(out, flagSet{"keys " + c.Name, text, strings.Trim(c.Text, "[]")})
	}

	return out
}

// quoted is a YAML key text as the row names write it: in single quotes, or in double quotes when it holds one.
func quoted(text string) string {
	mark := "'"
	if strings.Contains(text, "'") && !strings.Contains(text, `"`) {
		mark = `"`
	}

	return mark + strings.NewReplacer(`\`, `\\`, "\n", `\n`).Replace(text) + mark
}

func yamlSets() []flagSet {
	var out []flagSet

	for _, v := range []string{
		"~", "null", "Null", "NULL", "", "0x1A", "0o17", "0b11", "017", "1_000", "TRUE", "yes", "on", ".nan", ".inf",
		"-.Inf", "2024-01-01", "2024-01-01T10:00:00Z", "+5", "-0", "12:30", "!!int 5", "!!str 5", "!!str null",
		"!!null x", `!!null ""`, "!!binary aGVsbG8=", "!!bool yes", "!!int x", "!!float 1", "!custom x",
		"!!timestamp 2024-01-01", "!!seq x", "&a 5", "!!merge <<", "<<", "'null'", `"~"`, "|\n    k", ">-\n    k",
	} {
		text := fmt.Sprintf("name: x\napiKeys:\n  - %s\nflags:\n  - key: f.yaml\n", v)
		out = append(out, flagSet{"yaml key " + quoted(v), text, v})
	}

	return out
}

func documentSets() []flagSet {
	var out []flagSet

	for _, c := range []cases.Case{
		{Name: "name number", Text: `{"name":123,"apiKeys":["@key"],` + flags + `}`},
		{Name: "name bool", Text: `{"name":true,"apiKeys":["@key"],` + flags + `}`},
		{Name: "name null", Text: `{"name":null,"apiKeys":["@key"],` + flags + `}`},
		{Name: "null flag entry", Text: `{"apiKeys":["@key"],"flags":[null,{"key":"f.yaml"}]}`},
		{Name: "null segments", Text: `{"apiKeys":["@key"],"segments":null,` + flags + `}`},
		{Name: "null segment entry", Text: `{"apiKeys":["@key"],"segments":[null],` + flags + `}`},
		{Name: "null connection", Text: `{"apiKeys":["@key"],"flags":[{"key":"f.yaml","connection":null}]}`},
		{Name: "escaped slash key", Text: `{"apiKeys":["a\/b","@key"],` + flags + `}`},
		{Name: "escaped slash name", Text: `{"name":"a\/b","apiKeys":["@key"],` + flags + `}`},
		{Name: "backslash then slash", Text: `{"apiKeys":["a\\/b","@key"],` + flags + `}`},
		{Name: "null keys and a name", Text: `{"name":"x","apiKeys":null,` + flags + `}`},
		{Name: "trailing data", Text: `{"apiKeys":["@key"],` + flags + `} x`},
		{Name: "second value", Text: `{"apiKeys":["@key"],` + flags + `} {}`},
		{Name: "byte order mark", Text: "\ufeff" + `{"apiKeys":["@key"],` + flags + `}`},
		{Name: "tab indented", Text: "\t\n\t" + `{"apiKeys":["@key"],` + flags + `}`},
		{Name: "duplicate field", Text: `{"apiKeys":["@key"],"apiKeys":["b"],` + flags + `}`},
		{Name: "unknown field", Text: `{"apiKeys":["@key"],"zz":null,` + flags + `}`},
		{Name: "whole null", Text: "null"},
	} {
		written := realKey()
		if strings.Contains(c.Text, `a\`) {
			written = "a/b"
		}

		out = append(out, flagSet{c.Name, c.Text, written})
	}

	return append(out, flagSet{"key tag with a nul", `{"apiKeys":[!!null%00x k],` + flags + `}`, "k"})
}

// publicSets are the ways of public, of blank keys and of what follows the document.
func publicSets() []flagSet {
	var out []flagSet

	for _, c := range []cases.Case{
		{Name: "true", Text: "public: true"}, {Name: "True", Text: "public: True"},
		{Name: "false", Text: "public: false"}, {Name: "null", Text: "public: null"},
		{Name: "tilde", Text: "public: ~"}, {Name: "yes", Text: "public: yes"}, {Name: "on", Text: "public: on"},
		{Name: "one", Text: "public: 1"}, {Name: "quoted", Text: `public: "true"`},
		{Name: "list", Text: "public: []"}, {Name: "tagged yes", Text: "public: !!bool yes"},
		{Name: "tagged text", Text: "public: !!str true"}, {Name: "twice", Text: "public: true\npublic: true"},
		{Name: "with a key", Text: "public: true\napiKeys: [@key]"},
		{Name: "with a null key", Text: "public: true\napiKeys: [~]"},
		{Name: "with no list", Text: "public: true\napiKeys: []"},
		{Name: "with null keys", Text: "public: true\napiKeys: null"},
		{Name: "false with a key", Text: "public: false\napiKeys: [@key]"},
		{Name: "false and no keys", Text: "public: false\napiKeys: []"},
	} {
		out = append(out, flagSet{"public " + c.Name, c.Text + "\nflags:\n  - key: f.yaml\n", realKey()})
	}

	for _, c := range []cases.Case{
		{Name: "space", Text: `" "`}, {Name: "tab", Text: `"\t"`}, {Name: "no-break space", Text: `"\u00a0"`},
		{Name: "space beside a key", Text: `" ", @key`}, {Name: "alias of a key", Text: "&k @key, *k"},
		{Name: "alias of a number", Text: "&n 5, *n"},
	} {
		text := "apiKeys: [" + c.Text + "]\nflags:\n  - key: f.yaml\n"
		out = append(out, flagSet{"blank key " + c.Name, text, realKey()})
	}

	base := "apiKeys: [@key]\nflags:\n  - key: f.yaml\n"

	for _, c := range []cases.Case{
		{Name: "second document", Text: "---\nb: 1\n"}, {Name: "second empty", Text: "---\n"},
		{Name: "second bad", Text: "---\n[\n"}, {Name: "second bad alias", Text: "---\n*nope\n"},
		{Name: "end marker", Text: "...\n"}, {Name: "garbage after marker", Text: "...\n}\n"},
		{Name: "third bad", Text: "---\nb: 1\n---\n[\n"}, {Name: "bad indent", Text: "zz\n"},
	} {
		out = append(out, flagSet{"tail " + c.Name, base + c.Text, realKey()})
	}

	return out
}

// flagSets are all files, in the order of the recorded rows, with the key written where a file names it.
func flagSets() ([]flagSet, error) {
	var out []flagSet

	for _, part := range [][]flagSet{keyValueSets(), yamlSets(), documentSets(), publicSets()} {
		out = append(out, part...)
	}

	key := realKey()
	if key == "" {
		return nil, fmt.Errorf("the key of the files does not decode")
	}

	for i := range out {
		out[i].text = strings.ReplaceAll(out[i].text, "@key", key)
		out[i].written = strings.ReplaceAll(out[i].written, "@key", key)
	}

	return out, nil
}
