package refresh_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"semaffore.invalid/golden/live/refresh"
)

// built joins the pieces of a sample, so that no sample is one text of the source.
func built(pieces ...string) string {
	return strings.Join(pieces, "")
}

func TestAddHook(t *testing.T) {
	t.Parallel()

	const parse = "func Parse(data []byte, overrides *Overrides, opts LoadOptions) (*Config, error) {\n"

	tests := []struct {
		name    string
		source  string
		want    string
		wantErr error
	}{
		{name: "parse", source: parse + "}\n", want: parse + "\tcaptureDocument(data)\n}\n"},
		{name: "no parse", source: "package bootstrap\n", wantErr: refresh.ErrNoParse},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			got, err := refresh.AddHook([]byte(test.source))

			require.ErrorIs(t, err, test.wantErr)
			assert.Equal(t, test.want, string(got))
		})
	}
}

func TestDocuments(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		captured string
		want     []refresh.Document
		wantErr  bool
	}{
		{name: "nothing", want: []refresh.Document{}},
		{name: "sorted and once", captured: "\"b\"\n\"a\\n\"\n\"b\"\n", want: []refresh.Document{
			{Name: "go-test-0000", Doc: "a\n"}, {Name: "go-test-0001", Doc: "b"},
		}},
		{name: "not a string", captured: "{\n", wantErr: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			got, err := refresh.Documents([]byte(test.captured))

			assert.Equal(t, test.wantErr, err != nil)
			assert.Equal(t, test.want, got)
		})
	}
}

func TestNeutral(t *testing.T) {
	t.Parallel()

	canary := built("CAN", "ARY")
	words := built("PA", "SSW0RD") + " " + built("AK", "IA1") + " " + built("hun", "ter2")
	address := func(word string) string { return built("redis://u:", word) + built("@", "h") }
	spaced := address("a\u00a0b")

	tests := []struct {
		name    string
		doc     string
		want    string
		changed int
	}{
		{name: "plain", doc: "a: b", want: "a: b"},
		{name: "markers", doc: canary + "-one " + canary + "-two " + canary + "-one " + canary, want: "m-1 m-2 m-1 MARKER", changed: 1},
		{name: "words", doc: words, want: "WORD KEYID1 m-pw", changed: 1},
		{name: "userinfo", doc: address("pw"), want: address("x"), changed: 1},
		{name: "space is no password", doc: spaced, want: spaced},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			got, changed := refresh.Neutral([]refresh.Document{{Name: "n", Doc: test.doc}})

			assert.Equal(t, []refresh.Document{{Name: "n", Doc: test.want}}, got)
			assert.Equal(t, test.changed, changed)
		})
	}
}

func TestLayout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		documents []refresh.Document
		want      string
	}{
		{name: "none", want: "[]"},
		{name: "two", documents: []refresh.Document{{Name: "a", Doc: "<é>\n\x01"}, {Name: "b"}},
			want: "[\n{\n\"name\": \"a\",\n\"doc\": \"<é>\\n\\u0001\"\n},\n{\n\"name\": \"b\",\n\"doc\": \"\"\n}\n]"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			got, err := refresh.Layout(test.documents)

			require.NoError(t, err)
			assert.Equal(t, test.want, string(got))
		})
	}
}

func TestWrapped(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		text string
		want string
	}{
		{name: "empty"},
		{name: "short", text: "a", want: "YQ==\n"},
		{name: "two lines", text: strings.Repeat("a", 58), want: strings.Repeat("YWFh", 19) + "\nYQ==\n"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, test.want, string(refresh.Wrapped([]byte(test.text))))
		})
	}
}

func TestSameAnswers(t *testing.T) {
	t.Parallel()

	const rows = `{"name":"go-test-0000","go":"accept"}` + "\n" + `{"name":"base","go":"accept"}` + "\n"

	tests := []struct {
		name        string
		substituted string
		compared    int
		wantErr     error
	}{
		{name: "same", substituted: rows, compared: 1},
		{name: "changed", substituted: `{"name":"go-test-0000","go":"refuse"}`, compared: 1,
			wantErr: refresh.ErrChanged},
		{name: "a mutation is not compared", substituted: `{"name":"base","go":"refuse"}`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			compared, err := refresh.SameAnswers([]byte(test.substituted), []byte(rows))

			require.ErrorIs(t, err, test.wantErr)
			assert.Equal(t, test.compared, compared)
		})
	}
}
