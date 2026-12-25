package flagruntime_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// recordCase is one flag set: its files, what the store holds and the bounds.
type recordCase struct {
	Name string `json:"name"`
	// Flags and Segments are the bodies of the two files; Segments has no header.
	Flags    string `json:"flags"`
	Segments string `json:"segments"`
	// Store is the sets of the snapshot segments; they are loaded unless Unloaded is set.
	Store     map[string][]string `json:"store,omitempty"`
	Unloaded  bool                `json:"unloaded,omitempty"`
	Public    bool                `json:"public,omitempty"`
	TrimLower bool                `json:"trimLower,omitempty"`
	MaxID     int                 `json:"maxId,omitempty"`
	// IDs, Bytes, FlagBytes and SetBytes are the bounds; zero is the default.
	IDs       int `json:"ids,omitempty"`
	Bytes     int `json:"bytes,omitempty"`
	FlagBytes int `json:"flagBytes,omitempty"`
	SetBytes  int `json:"setBytes,omitempty"`
	// What semaphore answers.
	Awaited       int    `json:"awaited"`
	Configuration string `json:"configuration"`
	Tag           string `json:"tag"`
	Change        string `json:"change"`
}

// TestRecordInProcessSegments reads the cases of $CASES and writes them with the answers to $ROWS.
func TestRecordInProcessSegments(t *testing.T) {
	data, err := os.ReadFile(os.Getenv("CASES"))
	require.NoError(t, err)

	out := &bytes.Buffer{}
	enc := json.NewEncoder(out)
	enc.SetEscapeHTML(false)

	for line := range bytes.Lines(data) {
		var row recordCase

		require.NoError(t, json.Unmarshal(line, &row))
		record(t, &row)
		require.NoError(t, enc.Encode(row))
	}

	require.NoError(t, os.WriteFile(os.Getenv("ROWS"), out.Bytes(), 0o600))
}

func record(t *testing.T, row *recordCase) {
	t.Helper()

	resolver := &bootstrap.SegmentResolver{}
	if row.MaxID > 0 {
		resolver.MaxIDBytes = &row.MaxID
	}

	if row.TrimLower {
		resolver.Default.Normalize = bootstrap.NormalizeTrimLower
	}

	svc := newService(t)
	builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{
		SegmentStores: segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}},
		Segments: &segmentruntime.Env{
			Binder: &memBinder{source: segmenttest.NewMemorySource(row.Store)}, Resolver: resolver,
		},
		Inline: &flagruntime.InlineLimits{
			IDs: row.IDs, Bytes: row.Bytes, FlagBytes: row.FlagBytes, FlagSetBytes: row.SetBytes,
		},
	})

	var keys []string
	if !row.Public {
		keys = []string{keyA}
	}

	build := func(gen uint64) *flagruntime.FlagSet {
		return buildAndCommit(t, builder, content(gen, objs{
			"f1":      obj(flagruntime.KindFlags, []byte(row.Flags)),
			segObject: segObj(segHeader + row.Segments),
			setsName: setsObj(t, flagspec.FlagSet{
				Name: "a", Sources: src("f1"), SegmentSources: []string{segObject}, APIKeys: keys,
			}),
		})).Runtime.FlagSets["a"]
	}

	set := build(1)
	require.NotNil(t, set, row.Name)

	if row.Store != nil && !row.Unloaded {
		refresh(t, set, 1)
		set = build(2)
	}

	eval := flagruntime.NewEvaluator(svc, nil)

	body, _, ok := eval.ConfigBody(set, nil)
	require.True(t, ok, row.Name)

	tag, ok := eval.ConfigTag(set, nil)
	require.True(t, ok, row.Name)

	change, err := set.ChangeBody()
	require.NoError(t, err, row.Name)

	row.Awaited, row.Configuration, row.Change = len(set.AwaitedSnapshots()), string(body), string(change)
	row.Tag = `"cfg-` + strconv.FormatUint(tag, 16) + `"`
}

// TestRecordFlagRoutes builds the flag set of $FLAGS and writes to the directory $OUT the flag change answer and the
// flag configuration, of every flag and of the flags of $SOME, and to tags.txt the three tags.
func TestRecordFlagRoutes(t *testing.T) {
	flags, err := os.ReadFile(os.Getenv("FLAGS"))
	require.NoError(t, err)

	var some struct {
		Flags []string `json:"flags"`
	}

	require.NoError(t, json.Unmarshal([]byte(os.Getenv("SOME")), &some))

	svc := newService(t)
	builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{})
	set := buildAndCommit(t, builder, content(1, objs{
		"f1": obj(flagruntime.KindFlags, flags),
		setsName: setsObj(t, flagspec.FlagSet{
			Name: "a", Sources: src("f1"), APIKeys: []string{keyA},
		}),
	})).Runtime.FlagSets["a"]
	require.NotNil(t, set)

	write := func(name string, data []byte) {
		require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("OUT"), name), data, 0o600))
	}
	eval := flagruntime.NewEvaluator(svc, nil)
	tags := &bytes.Buffer{}

	for _, answer := range []struct {
		name string
		list []string
	}{{name: "flag_configuration_all.json"}, {name: "flag_configuration_some.json", list: some.Flags}} {
		body, _, ok := eval.ConfigBody(set, answer.list)
		require.True(t, ok, answer.name)

		tag, ok := eval.ConfigTag(set, answer.list)
		require.True(t, ok, answer.name)

		write(answer.name, body)
		tags.WriteString(`cfg-` + strconv.FormatUint(tag, 16) + "\n")
	}

	change, err := set.ChangeBody()
	require.NoError(t, err)
	write("flag_change.json", change)
	write("tags.txt", tags.Bytes())
}
