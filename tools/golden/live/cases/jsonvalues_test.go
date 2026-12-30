package cases_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"semaffore.invalid/golden/live/cases"
)

func TestJSONValues(t *testing.T) {
	t.Parallel()

	names := map[string]bool{}
	for _, value := range cases.JSONValues() {
		assert.False(t, names[value.Name], "%s twice", value.Name)
		names[value.Name] = true
	}

	assert.Len(t, names, 62)
}
