package pyjson_test

import (
	"encoding/json/jsontext"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"semaffore.invalid/golden/live/pyjson"
)

func TestMarshal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value any
		want  string
	}{
		{name: "spaces", value: map[string]any{"b": []int{1, 2}, "a": true}, want: `{"a": true, "b": [1, 2]}`},
		{name: "number texts kept", value: jsontext.Value(`[-0,1e21,1.50]`), want: `[-0, 1e21, 1.50]`},
		{name: "beyond ascii", value: "\x7f\u00a0\U0001f600<&>", want: `"\u007f\u00a0\ud83d\ude00<&>"`},
		{name: "controls", value: "a\tb\nc\x00", want: `"a\tb\nc\u0000"`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			got, err := pyjson.Marshal(test.value)

			require.NoError(t, err)
			assert.Equal(t, test.want, string(got))
		})
	}
}

func TestIndented(t *testing.T) {
	t.Parallel()

	got, err := pyjson.Indented(jsontext.Value(`{"a":[],"b":{},"c":["é",1]}`))

	require.NoError(t, err)
	assert.Equal(t, "{\n  \"a\": [],\n  \"b\": {},\n  \"c\": [\n    \"\\u00e9\",\n    1\n  ]\n}\n", string(got))
}
