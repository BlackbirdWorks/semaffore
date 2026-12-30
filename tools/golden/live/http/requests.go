package main

import (
	"slices"
	"strings"
)

type request struct {
	path    string
	headers []header
}

// singles are If-None-Match lines; t is the current ETag, quotes included, and bare is it without them.
func singles(t string) []string {
	bare := t[1 : len(t)-1]
	e := "é"
	w := "W/" + t
	rep := strings.Repeat

	return []string{
		// the forms of the issue
		t, w, "*", `"other"`, bare, "", ",", ",,", t + ", " + `"b"`, `"a", ` + t,
		`"x,` + t + `,y"`, `"a,*,b"`, `"open, ` + t, `"open, *`, `"` + e + `", ` + t,
		t + `, "` + e + `"`, `"*"`, "W/*", `"a", *`, `*, "a"`, `"a"x, ` + t, "abc , " + t,
		"W/", "w/" + t, strings.ToUpper(t), t + `, "x`,
		// weak forms
		"W/W/" + t, "W/ " + t, "W " + t, "/W" + t, `"a", ` + w, w + `, "a"`, `W/"a", ` + w,
		"W/" + bare, `W/"` + bare, "w/*", "W/*, " + t, "W/W/*",
		// star
		"**", "* ", " *", "*x", "x*", "* x", `*"`, `"*`, `*", ` + t, `"*", ` + t,
		`"*", *`, "*;", "'*'", "*, *",
		// empty elements and separators
		",,," + t, t + ",,,", " , , " + t, ", ,", " ", t + ",", "," + t, t + " " + t,
		t + ";" + t, `"a";` + t, `"a" ` + t, `"a"` + t, t + `"a"`, `"a",` + t, `""`, `"", ` + t,
		`""` + t, `"""`, `""", ` + t, `"` + t, t + `"`, `"` + t + `"`, `"a""b", ` + t,
		`"a" x "b", ` + t, `"a"x`, `"a" "b", ` + t,
		// spaces and tabs
		"\t" + t, t + "\t", "\t*\t", "\"a\"\t,\t" + t, "\"a\"\t" + t, "x\t, " + t, "x \t," + t,
		t + " \t , x", `"a b", ` + t, "\"a\tb\", " + t, "a b, " + t, t[:len(t)-1] + ` "`, "\"a\" \t, *",
		"W/\t" + t, "*\t,x", "\"a\"\t x, " + t,
		// quotes
		`"`, `x", ` + t, `x"y, ` + t, `x", "` + t, `a"b,c"d, ` + t, `"a,b,c", ` + t,
		`"a,` + bare + `"`, "'" + t + "'", `\` + t, `"a\", ` + t, `"a\"b", ` + t,
		bare + ", " + t, `"` + bare, bare + `"`, t[:len(t)-1], t[1:], t[:len(t)-2] + `"`,
		// bytes of 0x80 and above
		e, e + ", " + t, t + ", " + e, "\x80", "\x80, " + t, "\xff, " + t, "\"\xff\", " + t,
		"\"\x80\x81\", " + t, "\xa0*", "\xa0" + t, t + "\xa0", "\xc2\xa0*", "\xc2\x85" + t,
		"\"a\"\xa0, " + t, "\"a\"\xa0", "W/\x80, " + t, "\xef\xbb\xbf" + t, "\"open \xe9, " + t,
		"*\x80", "\xe2\x80\x8b*",
		// control bytes
		"\x01" + t, t + "\x01", "\x00", "a\x7fb, " + t, "a\x0bb, " + t, "a\x0cb, " + t,
		"\x1f*", "\"a\rb\", " + t,
		// long lists
		rep(`"a", `, 1000) + t, rep(`"a", `, 1000) + `"b"`, rep(",", 8000) + t, rep(`"`, 4000),
		rep(`"a`, 2000), rep(`"a"x,`, 1500) + t, rep(" ", 4000) + t, `"` + rep("a,", 4000) + `", ` + t,
		`"` + rep("a,", 4000), rep("a", 16000) + "," + t, t + `, "` + rep("z", 16000),
	}
}

// severalLines are requests with more than one If-None-Match line.
func severalLines(t string) [][]string {
	bare := t[1 : len(t)-1]
	a, open, w := `"a"`, `"open`, "W/"+t

	return [][]string{
		{a, t}, {t, a}, {a, a}, {"*", a}, {a, "*"}, {open, t}, {t, open},
		{open, "*"}, {a + ",", t}, {"", t}, {"", ""}, {`"x,`, bare}, {`"x`, t + `"`},
		{t[:len(t)-4], t[len(t)-4:]}, {`"a"x`, t}, {"é", t}, {"\xff", w}, {a, `"b", ` + t},
		append(slices.Repeat([]string{a}, 40), t),
		append(slices.Repeat([]string{a}, 90), t),
	}
}

// conditionalRequests are the requests of if_none_match.jsonl, in the order of its rows.
func conditionalRequests(tag string) []request {
	matching := func(path string, lines ...string) request {
		headers := make([]header, len(lines))
		for i, line := range lines {
			headers[i] = header{"If-None-Match", line}
		}

		return request{path, headers}
	}

	var out []request

	for _, line := range singles(tag) {
		out = append(out, matching(bulk, line))
	}

	for _, lines := range severalLines(tag) {
		out = append(out, matching(bulk, lines...))
	}

	out = append(out, matching(single, tag), matching(single, "*"), matching(single, "W/"+tag))

	// date and other conditional headers
	const past, future = "Mon, 01 Jan 2001 00:00:00 GMT", "Fri, 01 Jan 2100 00:00:00 GMT"

	for _, name := range []string{"If-Modified-Since", "If-Unmodified-Since", "If-Range"} {
		for _, value := range []string{
			past, future, "Friday, 01-Jan-99 00:00:00 GMT", "Fri Jan  1 00:00:00 2100", "2100-01-01T00:00:00Z", "0",
			"*", "not a date",
		} {
			out = append(out, request{bulk, []header{{name, value}}})
		}
	}

	for _, value := range []string{tag, `"other"`, "*"} {
		out = append(out, request{bulk, []header{{"If-Match", value}}})
	}

	return out
}
