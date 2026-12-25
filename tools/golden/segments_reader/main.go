// Command segments_reader prints one line for each segments document it builds: the text, whether semaphore's reader
// and validation accept it, and for an accepted one its definitions. See ../README.md.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/flagspec"
)

type row struct {
	Name     string       `json:"name"`
	Doc      string       `json:"doc"`
	Accept   bool         `json:"accept"`
	Segments []definition `json:"segments,omitempty"`
}

type definition struct {
	Name       string   `json:"name"`
	Connection *string  `json:"connection"`
	Members    []string `json:"members"`
	Mode       *string  `json:"mode"`
	Key        *string  `json:"key"`
	Layout     *string  `json:"layout"`
	MissingKey *string  `json:"missingKey"`
	OnError    *string  `json:"onError"`
	Version    *version `json:"version"`
	LRU        *lru     `json:"lru"`
}

type version struct {
	Value    *string `json:"value"`
	Key      *string `json:"key"`
	Interval *string `json:"interval"`
}

type lru struct {
	MaxEntries *int   `json:"maxEntries"`
	Shards     *int   `json:"shards"`
	TTL        *int64 `json:"ttl"`
	NegTTL     *int64 `json:"negativeTtl"`
	Enabled    *bool  `json:"enabled"`
	Hold       *bool  `json:"hold"`
}

func set(s string) *string {
	if s == "" {
		return nil
	}

	return &s
}

func nanos(d *flagspec.Duration) *int64 {
	if d == nil {
		return nil
	}

	n := int64(*d)

	return &n
}

func read(text string) (bool, []definition) {
	doc, _, err := flagspec.UnmarshalSegments([]byte(text))
	if err != nil || flagspec.ValidateSegments(doc) != nil {
		return false, nil
	}

	out := []definition{}

	for _, s := range doc.Segments {
		d := definition{
			Name: s.Name, Connection: set(s.Connection), Members: s.Members, Mode: set(s.Mode), Key: set(s.Key),
			Layout: set(s.Layout), MissingKey: set(s.MissingKey), OnError: set(s.OnError),
		}
		if v := s.Version; v != nil {
			d.Version = &version{Value: set(v.Value), Key: set(v.Key), Interval: set(v.Interval)}
		}

		if l := s.LRU; l != nil {
			d.LRU = &lru{l.MaxEntries, l.Shards, nanos(l.TTL), nanos(l.NegativeTTL), l.Enabled, l.Hold}
		}

		out = append(out, d)
	}

	return true, out
}

const header = "apiVersion: semaphore/v1\nkind: Segments\n"

// forms are the ways a value is written.
var forms = []string{
	``, `""`, `''`, `null`, `~`, `Null`, `x`, `"x y"`, `1`, `0`, `-1`, `+5`, `1.0`, `1.5`, `1e3`, `0x10`, `0o7`, `1_000`,
	`.nan`, `.inf`, `true`, `false`, `True`, `yes`, `"true"`, `"5"`, `2001-12-14`, `10s`, `"10s"`, `0s`, `-5s`, `50ms`,
	`25h`, `1h30m`, `[]`, `[a]`, `{}`, `{a: 1}`, `!!str 5`, `!!str ""`, `!!int "3"`, `!!int x`, `!!float 1`,
	`!!bool yes`, `!!null x`, `!!null ""`, `!!binary dms=`, `!!binary ""`, `!!binary "!!"`, `!custom x`, `!!seq x`,
	`*nope`, `&z x`, `!!timestamp 2001-12-14`, `"\u00e9"`, `18446744073709551616`, `9223372036854775808`,
}

type field struct {
	name  string
	base  []string // the other fields of the definition, as `key: value`
	valid []string
}

var (
	static   = []string{"name: a", "members: [x]"}
	snapshot = []string{"name: a", "connection: vk"}
	lookup   = []string{"name: a", "connection: vk", "mode: lookup"}
)

var fields = []field{
	{"name", []string{"members: [x]"}, []string{"b", "a_b-1", "-a", "A", "a.b", strings.Repeat("n", 64), strings.Repeat("n", 65)}},
	{"connection", []string{"name: a"}, []string{"vk", "a-1", "VK", "1a", "-a", "a_b", "a b", strings.Repeat("c", 63), strings.Repeat("c", 64)}},
	{"members", []string{"name: a"}, []string{"[x, y]", "[x, x]", "[null]", "[~]", `[""]`, "[1]", "[true]", "[2001-12-14]", "[1.5]",
		"[[x]]", "[{a: 1}]", "[!!str 1]", "[!!int 1]", "[!custom x]", "[!!binary dms=]", "[&m x, *m]", "[&m x]", "x",
		"[" + strings.Repeat("m", 4096) + "]", "[" + strings.Repeat("m", 4097) + "]", "!!seq [x]", "!!null [x]", "!custom [x]"}},
	{"mode", snapshot, []string{"snapshot", "lookup", "Snapshot", "other"}},
	{"mode", static, []string{"snapshot"}},
	{"key", snapshot, []string{"k", strings.Repeat("k", 512), strings.Repeat("k", 513)}},
	{"key", static, []string{"k"}},
	{"layout", lookup, []string{"set", "keys", "other"}},
	{"layout", snapshot, []string{"set", "keys"}},
	{"layout", static, []string{"set"}},
	{"missingKey", snapshot, []string{"notMember", "unknown", "member"}},
	{"missingKey", static, []string{"unknown"}},
	{"onError", snapshot, []string{"notMember", "unknown", "member", "other"}},
	{"onError", static, []string{"member"}},
	{"version", snapshot, []string{"{value: v1}", "{key: k}", "{key: k, interval: 5s}", "{value: v, key: k}", "{interval: 5s}",
		"{other: 1}", "!!null {value: v}", "!custom {value: v}"}},
	{"version", static, []string{"{value: v1}"}},
	{"lru", lookup, []string{"{maxEntries: 5}", "{enabled: false}", "{other: 1}", "!!null {maxEntries: 5}", "!custom {maxEntries: 5}"}},
	{"lru", snapshot, []string{"{maxEntries: 5}"}},
	{"lru", static, []string{"{maxEntries: 5}"}},
	{"unknown", static, []string{"{a: {b: 1}}", "[1, 2]", "&u {a: *u}"}},
}

// inner fields are inside version and lru.
var inner = []struct {
	block, name string
	base        []string
	valid       []string
	with        string
}{
	{"version", "value", snapshot, []string{"v1", strings.Repeat("v", 512), strings.Repeat("v", 513)}, ""},
	{"version", "key", snapshot, []string{"k", strings.Repeat("k", 512), strings.Repeat("k", 513)}, ""},
	{"version", "interval", snapshot, []string{"5s", "100ms", "24h", "99ms", "24h1s", "5", "abc"}, "key: k, "},
	{"lru", "maxEntries", lookup, []string{"1", "100000"}, ""},
	{"lru", "shards", lookup, []string{"1", "64"}, ""},
	{"lru", "ttl", lookup, []string{"30s", "1ns"}, ""},
	{"lru", "negativeTtl", lookup, []string{"5s"}, ""},
	{"lru", "enabled", lookup, []string{"true", "false"}, ""},
	{"lru", "hold", lookup, []string{"true", "false"}, ""},
}

func block(lines []string) string {
	return "segments:\n  - " + strings.Join(lines, "\n    ") + "\n"
}

func documents() []row {
	var rows []row

	add := func(name, doc string) { rows = append(rows, row{Name: name, Doc: doc}) }

	for n, f := range fields {
		for i, v := range slices.Concat(forms, f.valid) {
			add(fmt.Sprintf("field %s %d/%d", f.name, n, i), header+block(append(slices.Clone(f.base), f.name+": "+v)))
		}

		add("field missing "+fmt.Sprint(n), header+block(f.base))
		if len(f.valid) > 0 {
			line := f.name + ": " + f.valid[0]
			add(fmt.Sprintf("field duplicate %d", n), header+block(append(slices.Clone(f.base), line, line)))
			add(fmt.Sprintf("field aliased %d", n), header+"x: &v "+f.valid[0]+"\n"+block(append(slices.Clone(f.base), f.name+": *v")))
			add(fmt.Sprintf("field merged %d", n), header+"x: &v {"+line+"}\n"+block(append(slices.Clone(f.base), "<<: *v")))
		}
	}

	for n, f := range inner {
		for i, v := range slices.Concat(forms, f.valid) {
			value := fmt.Sprintf("%s: {%s%s: %s}", f.block, f.with, f.name, v)
			add(fmt.Sprintf("inner %s.%s %d/%d", f.block, f.name, n, i), header+block(append(slices.Clone(f.base), value)))
		}

		line := f.name + ": " + f.valid[0]
		base := slices.Clone(f.base)
		add("inner duplicate "+f.name, header+block(append(base, f.block+": {"+f.with+line+", "+line+"}")))
		add("inner aliased "+f.name, header+"x: &v "+f.valid[0]+"\n"+block(append(slices.Clone(f.base), f.block+": {"+f.with+f.name+": *v}")))
		add("inner merged "+f.name, header+"x: &v {"+line+"}\n"+block(append(slices.Clone(f.base), f.block+": {"+f.with+"<<: *v}")))
	}

	def := "segments: [{name: a, members: [x]}]\n"

	for _, key := range []string{"apiVersion", "kind", "segments"} {
		valid := map[string]string{"apiVersion": "semaphore/v1", "kind": "Segments", "segments": "[{name: a, members: [x]}]"}
		extra := []string{valid[key], `"` + valid[key] + `"`, "!!str " + valid[key], "&h " + valid[key]}
		if key == "apiVersion" {
			extra = append(extra, "!!binary c2VtYXBob3JlL3Yx", "!custom semaphore/v1", "!!int semaphore/v1")
		}

		if key == "kind" {
			extra = append(extra, "!!binary U2VnbWVudHM=", "!custom Segments", "segments")
		}

		for i, v := range slices.Concat(forms, extra) {
			doc := ""
			for _, k := range []string{"apiVersion", "kind", "segments"} {
				if k == key {
					doc += k + ": " + v + "\n"
				} else {
					doc += k + ": " + valid[k] + "\n"
				}
			}

			add(fmt.Sprintf("top %s %d", key, i), doc)
		}
	}

	for i, item := range []string{"null", "~", "", `""`, "x", "1", "[]", "{}", "!!null {name: a, members: [x]}",
		"!custom {name: a, members: [x]}", "!!map {name: a, members: [x]}", "!!null x", "!!str x", "&d {name: a, members: [x]}"} {
		add(fmt.Sprintf("item %d", i), header+"segments:\n  - "+item+"\n")
		add(fmt.Sprintf("item beside %d", i), header+"segments:\n  - "+item+"\n  - {name: b, members: []}\n")
	}

	whole := header + def

	for name, doc := range map[string]string{
		"empty": "", "comment only": "# c\n", "null": "~\n", "no header": def, "only apiVersion": "apiVersion: semaphore/v1\n" + def,
		"only kind": "kind: Segments\n" + def, "header only": header, "null tagged top": "--- !!null\n" + whole,
		"custom tagged top": "--- !custom\n" + whole, "str tagged top": "--- !!str\n" + whole,
		"merged header": "h: &h {apiVersion: semaphore/v1, kind: Segments}\n<<: *h\n" + def,
		"two documents": whole + "---\n" + whole, "explicit start": "---\n" + whole, "explicit end": whole + "...\n",
		"leading end": "...\n" + whole, "bom": "\ufeff" + whole, "two boms": "\ufeff\ufeff" + whole,
		"bom before segments": header + "\ufeff" + def, "crlf": strings.ReplaceAll(whole, "\n", "\r\n"),
		"cr": strings.ReplaceAll(whole, "\n", "\r"), "nel": strings.ReplaceAll(whole, "\n", "\u0085"),
		"ls": strings.ReplaceAll(whole, "\n", "\u2028"), "ps": strings.ReplaceAll(whole, "\n", "\u2029"),
		"control in comment": "# \x01\n" + whole, "del in comment": "# \x7f\n" + whole, "c1 in comment": "# \u0081\n" + whole,
		"noncharacter in comment": "# \ufffe\n" + whole, "tab in comment": "#\t\n" + whole,
		"yaml 1.1": "%YAML 1.1\n---\n" + whole, "yaml 1.2": "%YAML 1.2\n---\n" + whole,
		"number key": whole + "1: x\n", "null key": whole + "~: x\n", "duplicate unknown": whole + "u: 1\nu: 2\n",
		"nested duplicate unknown": whole + "u: {a: 1, a: 2}\n", "huge integer unknown": whole + "u: 99999999999999999999999\n",
		"bad int unknown": whole + "u: !!int x\n", "tab only": "\t\n",
		"json":                 `{"apiVersion":"semaphore/v1","kind":"Segments","segments":[{"name":"a","members":["x"]}]}`,
		"json del in member":   "{\"apiVersion\":\"semaphore/v1\",\"kind\":\"Segments\",\"segments\":[{\"name\":\"a\",\"members\":[\"x\x7f\"]}]}",
		"json escaped pair":    `{"apiVersion":"semaphore/v1","kind":"Segments","segments":[{"name":"a","members":["\ud83d\ude00"]}]}`,
		"json lone surrogate":  `{"apiVersion":"semaphore/v1","kind":"Segments","segments":[{"name":"a","members":["\ud800"]}]}`,
		"json huge number":     `{"apiVersion":"semaphore/v1","kind":"Segments","segments":[],"u":1e999}`,
		"json number member":   `{"apiVersion":"semaphore/v1","kind":"Segments","segments":[{"name":"a","members":[1]}]}`,
		"json float entries":   `{"apiVersion":"semaphore/v1","kind":"Segments","segments":[{"name":"a","connection":"vk","mode":"lookup","lru":{"maxEntries":1.0}}]}`,
		"duplicate name":       header + "segments: [{name: a, members: []}, {name: a, members: []}]\n",
		"both":                 header + "segments: [{name: a, members: [], connection: vk}]\n",
		"neither":              header + "segments: [{name: a}]\n",
		"segments empty":       header + "segments: []\n",
		"definitions aliased":  header + "segments: [&d {name: a, members: [x]}, *d]\n",
		"definition merged":    header + "b: &b {members: [x]}\nsegments: [{<<: *b, name: a}]\n",
		"merge list":           header + "b: &b {members: [x]}\nc: &c {name: a}\nsegments: [{<<: [*b, *c]}]\n",
		"explicit beats merge": header + "b: &b {name: zz, members: [y]}\nsegments: [{<<: *b, name: a}]\n",
		"members alias":        header + "m: &m [x, y]\nsegments: [{name: a, members: *m}]\n",
	} {
		add(name, doc)
	}

	for name, value := range jsonValues() {
		add("json value "+name, `{"apiVersion":"semaphore/v1","kind":"Segments","segments":[{"name":"a","members":[`+
			value+`]}]}`)
	}

	slices.SortFunc(rows, func(a, b row) int { return strings.Compare(a.Name, b.Name) })

	return rows
}

// jsonValues are JSON texts, each placed as a member of a static segment: the Go reader takes a text that is one JSON
// value through its JSON reader.
func jsonValues() map[string]string {
	values := map[string]string{
		"plain string":                 "\"abc\"",
		"raw c1 80":                    "\"a\u0080b\"",
		"raw c1 9f":                    "\"a\u009fb\"",
		"raw nel":                      "\"a\u0085b\"",
		"raw nbsp":                     "\"a\u00a0b\"",
		"raw ls":                       "\"a\u2028b\"",
		"raw ps":                       "\"a\u2029b\"",
		"raw bom":                      "\"a\ufeffb\"",
		"raw fffe":                     "\"a\ufffeb\"",
		"raw ffff":                     "\"a\uffffb\"",
		"raw astral":                   "\"a\U0001f600b\"",
		"escape nul":                   "\"a\\u0000b\"",
		"escape del":                   "\"a\\u007fb\"",
		"escape c1":                    "\"a\\u0080b\"",
		"escape lone low":              "\"a\\udc00b\"",
		"escape swapped":               "\"a\\udc00\\ud800b\"",
		"escape fffe":                  "\"a\\ufffeb\"",
		"escape slash":                 "\"a\\/b\"",
		"escape bad x":                 "\"a\\x41b\"",
		"escape nel":                   "\"a\\u0085b\"",
		"escape ls":                    "\"a\\u2028b\"",
		"raw tab in string":            "\"a\tb\"",
		"raw newline in string":        "\"a\nb\"",
		"number 1":                     "1",
		"number 1.0":                   "1.0",
		"number -0":                    "-0",
		"number -0.0":                  "-0.0",
		"number 1e3":                   "1e3",
		"number 1E+3":                  "1E+3",
		"number 1.5e-3":                "1.5e-3",
		"number 0.1":                   "0.1",
		"number 100000000000000000000": "100000000000000000000",
		"number 9223372036854775807":   "9223372036854775807",
		"number 9223372036854775808":   "9223372036854775808",
		"number 18446744073709551615":  "18446744073709551615",
		"number 18446744073709551616":  "18446744073709551616",
		"number -9223372036854775809":  "-9223372036854775809",
		"number 1e21":                  "1e21",
		"number 1e308":                 "1e308",
		"number 1e999":                 "1e999",
		"number -1e999":                "-1e999",
		"number 1e-999":                "1e-999",
		"number 01":                    "01",
		"number +1":                    "+1",
		"number .5":                    ".5",
		"number 1.":                    "1.",
		"number 0x10":                  "0x10",
		"number NaN":                   "NaN",
		"number Infinity":              "Infinity",
		"dup keys":                     "{\"k\":1,\"k\":2}",
		"dup keys nested":              "{\"k\":{\"a\":1,\"a\":2}}",
		"trailing comma":               "[1,]",
		"comment":                      "[1 /* c */]",
		"single quoted":                "'a'",
		"true":                         "true",
		"null":                         "null",
		"merge key":                    "{\"<<\":{\"a\":1},\"b\":2}",
		"date text":                    "\"2024-01-01\"",
		"deep 250":                     strings.Repeat("[", 250) + strings.Repeat("]", 250),
	}

	return values
}

func main() {
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)

	for _, r := range documents() {
		r.Accept, r.Segments = read(r.Doc)
		if err := enc.Encode(r); err != nil {
			panic(err)
		}
	}
}
