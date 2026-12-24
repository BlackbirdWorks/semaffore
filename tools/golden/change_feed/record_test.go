package flagruntime

import (
	"context"
	"encoding/json"
	"maps"
	"os"
	"slices"
	"testing"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

type files struct {
	Flags, Segments, One, Two string
}

type told struct {
	FlagSet string   `json:"flagSet"`
	Tag     string   `json:"tag"`
	Added   []string `json:"added"`
	Deleted []string `json:"deleted"`
	Updated []string `json:"updated"`
}

type row struct {
	Name string `json:"name"`
	Tag  string `json:"tag"`
	// Public is the tag of the merged public flag set.
	Public  string `json:"public"`
	Changes []told `json:"changes"`
}

func names[V any](flags map[string]V) []string {
	return slices.AppendSeq([]string{}, slices.Values(slices.Sorted(maps.Keys(flags))))
}

// TestRecordChangeFeed builds each step of STEPS after the one before, as the relay does, and writes what the change
// feed is told to ROWS.
func TestRecordChangeFeed(t *testing.T) {
	data, err := os.ReadFile(os.Getenv("STEPS"))
	if err != nil {
		t.Fatal(err)
	}

	var steps []struct {
		Name  string
		Files files
	}
	if err := json.Unmarshal(data, &steps); err != nil {
		t.Fatal(err)
	}

	object := func(kind string, body []byte) Object {
		return Object{
			Kind: kind, Format: flagspec.FormatYAML, Checksum: flagspec.ChecksumOf(body).Value, Bytes: body,
		}
	}

	sets, err := flagspec.MarshalFlagSet(&flagspec.FlagSetFile{FlagSets: []flagspec.FlagSet{
		{Name: "a", Sources: []string{"flags"}, SegmentSources: []string{"segments"}, APIKeys: []string{"k"}},
		{Name: "one", Sources: []string{"one"}},
		{Name: "two", Sources: []string{"two"}},
	}})
	if err != nil {
		t.Fatal(err)
	}

	svc := flagdef.NewService()
	defer svc.Close()

	builder := NewBuilder(svc, BuilderOptions{DisableInProcess: true})
	rows := make([]row, 0, len(steps))

	for idx, step := range steps {
		built, err := builder.Build(context.Background(), &Content{Generation: uint64(idx + 1), Objects: map[string]Object{
			"sets":     object(KindFlagSets, sets),
			"flags":    object(KindFlags, []byte(step.Files.Flags)),
			"segments": object(KindSegments, []byte(step.Files.Segments)),
			"one":      object(KindFlags, []byte(step.Files.One)),
			"two":      object(KindFlags, []byte(step.Files.Two)),
		}})
		if err != nil {
			t.Fatal(err)
		}

		builder.Commit(built)

		out := row{
			Name: step.Name, Tag: built.Runtime.FlagSets["a"].ConfigETag(), Public: built.Runtime.Public.ConfigETag(),
			Changes: []told{},
		}

		for _, item := range built.Rebuilt {
			diff := diffFlagSets(item.Old, item.New)
			if diff.HasDiff() {
				out.Changes = append(out.Changes, told{
					FlagSet: item.Name, Tag: item.New.ConfigETag(), Added: names(diff.Added),
					Deleted: names(diff.Deleted), Updated: names(diff.Updated),
				})
			}
		}

		rows = append(rows, out)
	}

	data, err = json.MarshalIndent(rows, "", " ")
	if err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(os.Getenv("ROWS"), append(data, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
}
