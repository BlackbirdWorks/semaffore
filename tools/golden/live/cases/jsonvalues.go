// Package cases holds the cases that more than one recorder of a running relay serves.
package cases

import "strings"

// Case is a text under a name.
type Case struct {
	Name string
	Text string
}

// JSONValues are the ways one JSON value can be written, in the order of the recorded rows.
func JSONValues() []Case {
	strs := []Case{
		{"plain string", "\"abc\""},
		{"raw del", "\"a\x7fb\""},
		{"raw c1 80", "\"a\u0080b\""},
		{"raw c1 9f", "\"a\u009fb\""},
		{"raw nel", "\"a\u0085b\""},
		{"raw nbsp", "\"a\u00a0b\""},
		{"raw ls", "\"a\u2028b\""},
		{"raw ps", "\"a\u2029b\""},
		{"raw bom", "\"a\ufeffb\""},
		{"raw fffe", "\"a\ufffeb\""},
		{"raw ffff", "\"a\uffffb\""},
		{"raw astral", "\"a\U0001f600b\""},
		{"escape nul", `"a\u0000b"`},
		{"escape del", `"a\u007fb"`},
		{"escape c1", `"a\u0080b"`},
		{"escape pair", `"a\ud83d\ude00b"`},
		{"escape lone high", `"a\ud800b"`},
		{"escape lone low", `"a\udc00b"`},
		{"escape swapped", `"a\udc00\ud800b"`},
		{"escape fffe", `"a\ufffeb"`},
		{"escape slash", `"a\/b"`},
		{"escape bad x", `"a\x41b"`},
		{"escape nel", `"a\u0085b"`},
		{"escape ls", `"a\u2028b"`},
		{"raw tab in string", "\"a\tb\""},
		{"raw newline in string", "\"a\nb\""},
	}

	numbers := []string{
		"1", "1.0", "-0", "-0.0", "1e3", "1E+3", "1.5e-3", "0.1", "100000000000000000000", "9223372036854775807",
		"9223372036854775808", "18446744073709551615", "18446744073709551616", "-9223372036854775809", "1e21",
		"1e308", "1e999", "-1e999", "1e-999", "01", "+1", ".5", "1.", "0x10", "NaN", "Infinity",
	}

	for _, number := range numbers {
		strs = append(strs, Case{"number " + number, number})
	}

	return append(strs,
		Case{"dup keys", `{"k":1,"k":2}`},
		Case{"dup keys nested", `{"k":{"a":1,"a":2}}`},
		Case{"trailing comma", "[1,]"},
		Case{"comment", "[1 /* c */]"},
		Case{"single quoted", "'a'"},
		Case{"true", "true"},
		Case{"null", "null"},
		Case{"merge key", `{"<<":{"a":1},"b":2}`},
		Case{"date text", `"2024-01-01"`},
		Case{"deep 250", strings.Repeat("[", 250) + strings.Repeat("]", 250)},
	)
}
