package pyjson_test

import (
	"encoding/json/jsontext"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"semaffore.invalid/golden/live/pyjson"
)

func TestFloat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		want   string
		number float64
	}{
		{name: "whole", number: 3, want: "3.0"},
		{name: "negative zero", number: math.Copysign(0, -1), want: "-0.0"},
		{name: "large", number: 1e20, want: "1e+20"},
		{name: "small", number: 1e-5, want: "1e-05"},
		{name: "infinite", number: math.Inf(-1), want: "-Infinity"},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, test.want, pyjson.Float(test.number))
		})
	}
}

func TestNumbers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value string
		want  string
	}{
		{name: "integers kept", value: `[1,9223372036854775808]`, want: `[1,9223372036854775808]`},
		{name: "negative zero", value: `{"b":-0,"a":1E3}`, want: `{"b":-0.0,"a":1000.0}`},
		{name: "string", value: `"-0"`, want: `"-0"`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			got, err := pyjson.Numbers(jsontext.Value(test.value))

			require.NoError(t, err)
			assert.Equal(t, test.want, string(got))
		})
	}
}
