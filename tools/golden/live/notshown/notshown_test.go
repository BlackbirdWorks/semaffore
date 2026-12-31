package notshown_test

import (
	"encoding/json/jsontext"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"semaffore.invalid/golden/live/notshown"
)

func TestDrop(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		doc     string
		want    string
		dropped bool
	}{
		{name: "nothing to drop", doc: `{"b": 1, "a": [1.50, "x"]}`, want: `{"b":1,"a":[1.50,"x"]}`},
		{
			name:    "a member at the top",
			doc:     `{"a": 1, "lastPass": 7, "b": 2}`,
			want:    `{"a":1,"b":2}`,
			dropped: true,
		},
		{
			name:    "members in objects of a list",
			doc:     `{"s": [{"lastPass": {"x": 1}}, {"lastPass": null, "passes": 3}]}`,
			want:    `{"s":[{},{"passes":3}]}`,
			dropped: true,
		},
		{name: "the name as a value", doc: `["lastPass", {"a": "lastPass"}]`, want: `["lastPass",{"a":"lastPass"}]`},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			kept, dropped, err := notshown.Drop(jsontext.Value(test.doc))

			require.NoError(t, err)
			assert.Equal(t, test.want, string(kept))
			assert.Equal(t, test.dropped, dropped)
		})
	}
}
