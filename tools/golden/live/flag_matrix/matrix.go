package main

import (
	"fmt"
	"slices"
	"strings"

	"semaffore.invalid/golden/live/cases"
)

const (
	anchors = "zz: {s: &s abc, i: &i 5, m: &m {a: 1}, l: &l [1], n: &n ~}"
	match   = `'k eq "x"'`
	first   = "2030-01-01T00:00:00Z"
	second  = "2031-01-01T00:00:00Z"
)

// member is one key of a YAML mapping in flow or block style.
type member struct{ key, value string }

type mapping []member

// with is the mapping with key set to value: in its place when it is there, at the end when it is not.
func (m mapping) with(key, value string) mapping {
	out := slices.Clone(m)

	i := slices.IndexFunc(out, func(have member) bool { return have.key == key })
	if i < 0 {
		return append(out, member{key, value})
	}

	out[i].value = value

	return out
}

func (m mapping) flow() string {
	parts := make([]string, len(m))
	for i, one := range m {
		parts[i] = one.key + ": " + one.value
	}

	return "{" + strings.Join(parts, ", ") + "}"
}

// flag is a flag file of one flag whose fields are those of a plain flag with over set.
func flag(over ...member) string {
	fields := mapping{{"variations", "{a: 1, b: 2}"}, {"defaultRule", "{variation: a}"}}
	for _, one := range over {
		fields = fields.with(one.key, one.value)
	}

	var body strings.Builder

	for _, one := range fields {
		body.WriteString("  " + one.key + ": " + one.value + "\n")
	}

	return "@f:\n  " + anchors + "\n" + body.String()
}

func field(key, value string) string { return flag(member{key, value}) }

func targeting(rule mapping) string { return field("targeting", "["+rule.flow()+"]") }

func matching(extra ...member) mapping { return append(mapping{{"query", match}}, extra...) }

// schedule is a flag with one scheduled step.
func schedule(key, value string) string {
	return field("scheduledRollout", "["+mapping{{"date", first}}.with(key, value).flow()+"]")
}

// slot is a place of the flag model: build writes the file that has a form there.
type slot struct {
	name  string
	build func(form string) string
}

func flagSlots() []slot {
	var out []slot

	for _, key := range []string{
		"version", "disable", "trackEvents", "bucketingKey", "converter", "metadata", "variations", "targeting",
		"defaultRule", "scheduledRollout", "experimentation", "spanAttributes",
	} {
		out = append(out, slot{"flag." + key, func(v string) string { return field(key, v) }})
	}

	return append(out,
		slot{"flag.variations.a", func(v string) string { return field("variations", "{a: "+v+", b: 2}") }},
		slot{"flag.metadata.m", func(v string) string { return field("metadata", "{m: "+v+"}") }},
		slot{"flag.experimentation.start", func(v string) string {
			return field("experimentation", "{start: "+v+", end: "+second+"}")
		}},
		slot{"flag.experimentation.end", func(v string) string {
			return field("experimentation", "{start: "+first+", end: "+v+"}")
		}},
		slot{"flag.spanAttributes.requestHeaders", func(v string) string {
			return field("spanAttributes", "{requestHeaders: "+v+"}")
		}},
		slot{"flag.spanAttributes.flagMetadata", func(v string) string {
			return field("spanAttributes", "{flagMetadata: "+v+"}")
		}},
		slot{"flag.targeting[0]", func(v string) string { return field("targeting", "["+v+"]") }})
}

func ruleSlots() []slot {
	var out []slot

	for _, key := range []string{
		"name", "query", "variation", "percentage", "progressiveRollout", "disable", "onError",
	} {
		out = append(out,
			slot{"rule." + key, func(v string) string {
				return targeting(matching(member{"variation", "b"}).with(key, v))
			}},
			slot{"default." + key, func(v string) string {
				return field("defaultRule", mapping{{"variation", "a"}}.with(key, v).flow())
			}})
	}

	split := func(a, b string) member { return member{"percentage", "{a: " + a + ", b: " + b + "}"} }

	return append(out,
		slot{"rule.percentage.a", func(v string) string { return targeting(matching(split(v, "50"))) }},
		slot{"rule.percentage.b", func(v string) string { return targeting(matching(split("50", v))) }},
		slot{"default.percentage.a", func(v string) string {
			return field("defaultRule", mapping{split(v, "50")}.flow())
		}},
		slot{"rule.queryAndName", func(v string) string {
			return targeting(mapping{{"name", v}, {"query", v}, {"variation", "b"}})
		}})
}

func progressiveSlots() []slot {
	start := mapping{{"variation", "a"}, {"percentage", "0"}, {"date", first}}
	end := mapping{{"variation", "b"}, {"percentage", "100"}, {"date", second}}

	rollout := func(initial, final string) string {
		steps := "{initial: " + initial + ", end: " + final + "}"

		return targeting(matching(member{"progressiveRollout", steps}))
	}

	var out []slot

	for _, part := range []struct {
		build func(step string) string
		name  string
		step  mapping
	}{
		{name: "initial", step: start, build: func(step string) string { return rollout(step, end.flow()) }},
		{name: "end", step: end, build: func(step string) string { return rollout(start.flow(), step) }},
	} {
		out = append(out, slot{"prog." + part.name, part.build})

		for _, one := range part.step {
			out = append(out, slot{"prog." + part.name + "." + one.key, func(v string) string {
				return part.build(part.step.with(one.key, v).flow())
			}})
		}
	}

	return out
}

func scheduleSlots() []slot {
	out := []slot{{"sched[0]", func(v string) string { return field("scheduledRollout", "["+v+"]") }}}

	for _, key := range []string{
		"date", "disable", "trackEvents", "version", "bucketingKey", "metadata", "variations", "targeting",
		"defaultRule", "experimentation",
	} {
		out = append(out, slot{"sched." + key, func(v string) string { return schedule(key, v) }})
	}

	rules := func(rule mapping) string { return schedule("targeting", "["+rule.flow()+"]") }

	return append(out,
		slot{"sched.variations.a", func(v string) string { return schedule("variations", "{a: "+v+"}") }},
		slot{"sched.metadata.m", func(v string) string { return schedule("metadata", "{m: "+v+"}") }},
		slot{"sched.targeting[0]", func(v string) string { return schedule("targeting", "["+v+"]") }},
		slot{"sched.targeting[0].variation", func(v string) string {
			return rules(matching(member{"variation", v}))
		}},
		slot{"sched.targeting[0].percentage.a", func(v string) string {
			return rules(matching(member{"percentage", "{a: " + v + ", b: 50}"}))
		}},
		slot{"sched.defaultRule.variation", func(v string) string {
			return schedule("defaultRule", mapping{{"variation", v}}.flow())
		}},
		slot{"sched.experimentation.start", func(v string) string {
			return schedule("experimentation", "{start: "+v+", end: "+second+"}")
		}},
		slot{"top.flagvalue", func(v string) string { return "@f: " + v + "\n" }})
}

// forms are the ways a YAML value can be written.
func forms() []string {
	return []string{
		"a", "!!str a", `"a"`, "abc", "'abc'", `"abc"`, "!!str 5", "!!int 5", "!!int abc", "!!float 1.5",
		"!!bool true", "!!bool yes", `!!null ""`, "!!binary aGk=", "!!timestamp 2030-01-01", "yes", "on", "y",
		"true", "5", "0o17", "017", "1_000", "+1", ".inf", ".nan", "~", "", "1:30", "2030-01-01",
		"+18446744073709551615", "{a: 1}", "{a: ~}", "[1]", "[~]", "[]", "*s", "*i", "*m", "*n",
	}
}

// matrixCase is one flag file; @ in yaml stands for the prefix that makes its flag key unique.
type matrixCase struct{ slot, yaml string }

// jsonFiles are the flag files that are one JSON value: the Go relay reads such a text with its JSON reader and then
// with its YAML one.
func jsonFiles() []matrixCase {
	const fields = `"@f":{"variations":{"a":1},"defaultRule":{"variation":"a"}}`

	var out []matrixCase

	for _, value := range cases.JSONValues() {
		file := fmt.Sprintf(`{"@f":{"variations":{"a":%s},"defaultRule":{"variation":"a"}}}`, value.Text)
		out = append(out, matrixCase{"json", file})
	}

	for _, file := range []string{
		"\ufeff{" + fields + "}",
		"\x7f{" + fields + "}",
		"{" + fields + "} x",
		"{" + fields + "} {}",
		"\t\n\t{" + fields + "}",
		"{" + fields + "}\x00",
		"{" + fields + "," + fields + "}",
		`{"@f":{"variations":{"a":1},"variations":{"a":2},"defaultRule":{"variation":"a"}}}`,
		"{\"@f\x7f\":{\"variations\":{\"a\":1},\"defaultRule\":{\"variation\":\"a\"}}}",
		`{"@f":{"variations":{"a":1},"defaultRule":{"percentage":{"a":1e999}}}}`,
		`{"@f":{"variations":{"a":1},"zz":1e999,"defaultRule":{"variation":"a"}}}`,
	} {
		out = append(out, matrixCase{"json", file})
	}

	return out
}

// matrix is every case, in the order of the recorded rows.
func matrix() []matrixCase {
	var out []matrixCase

	for _, one := range slices.Concat(flagSlots(), ruleSlots(), progressiveSlots(), scheduleSlots()) {
		for _, form := range forms() {
			out = append(out, matrixCase{one.name, one.build(form)})
		}
	}

	return append(out, jsonFiles()...)
}
