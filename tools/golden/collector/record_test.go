// The recorder of crates/semaffore-http/tests/fixtures/golden/collector_rows.jsonl. golden.yaml copies it into
// internal/relay/handler/semaphore of semaphore, whose test types and recorded bodies it uses, and runs it with ROWS
// naming the file to write.
package semaphore_test

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	controller "github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// refusedByTheOtherReader are the bodies that semaphore reads and the Rust relay refuses, with why.
var refusedByTheOtherReader = map[string]string{
	"request shape 30": "reads it: nested deeper than the JSON library here allows",
	"request shape 32": "reads it: nested deeper than the JSON library here allows",
}

type zzRow struct {
	Name       string  `json:"name"`
	Body       *string `json:"body,omitempty"`
	BodyBase64 string  `json:"bodyBase64,omitempty"`
	Ingested   *int    `json:"ingested,omitempty"`
	Dropped    *int    `json:"dropped,omitempty"`
	Events     *[]any  `json:"events,omitempty"`
	Refused    int     `json:"refused,omitempty"`
	Semaphore  string  `json:"semaphore,omitempty"`
}

type zzFeature struct {
	Event        string `json:"event"`
	Kind         string `json:"kind"`
	ContextKind  string `json:"contextKind"`
	UserKey      string `json:"userKey"`
	CreationDate int64  `json:"creationDate"`
	Key          string `json:"key"`
	Variation    string `json:"variation"`
	Value        any    `json:"value"`
	Default      bool   `json:"default"`
	Version      string `json:"version"`
	Source       string `json:"source"`
	Metadata     any    `json:"metadata"`
}

type zzTracking struct {
	Event        string `json:"event"`
	Kind         string `json:"kind"`
	ContextKind  string `json:"contextKind"`
	UserKey      string `json:"userKey"`
	CreationDate int64  `json:"creationDate"`
	Key          string `json:"key"`
	Context      any    `json:"context"`
	Details      any    `json:"details"`
}

// TestRecordCollector writes what the collector makes of each body of collect_inputs to the public flag set.
func TestRecordCollector(t *testing.T) {
	text, err := collectFixtures.ReadFile("testdata/fixtures/" + collectInputsFile)
	require.NoError(t, err)

	var inputs []collectInput
	require.NoError(t, json.Unmarshal(text, &inputs))

	out := &bytes.Buffer{}
	enc := json.NewEncoder(out)
	enc.SetEscapeHTML(false)

	for _, in := range inputs {
		require.NoError(t, enc.Encode(zzRecord(t, in.Name, in.bytes(t))))
	}

	require.NoError(t, os.WriteFile(os.Getenv("ROWS"), out.Bytes(), 0o600))
}

func zzRecord(t *testing.T, name string, body []byte) zzRow {
	t.Helper()

	row := zzRow{Name: name}
	if utf8.Valid(body) {
		row.Body = new(string(body))
	} else {
		row.BodyBase64 = base64.StdEncoding.EncodeToString(body)
	}

	if why, refused := refusedByTheOtherReader[name]; refused {
		row.Refused, row.Semaphore = 400, why

		return row
	}

	set := &toldSet{recordingSet{told: true}}
	ctrl := controller.NewCollectEvalData(publicResolver{set: set}, &metric.Metrics{}, 0)

	got, err := ctrl.Handle(t.Context(), &controller.CollectEvalDataInput{
		Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: body,
	})
	if err != nil {
		httpErr, ok := errors.AsType[*helper.HTTPError](err)
		require.True(t, ok, "%s: %v", name, err)

		row.Refused = httpErr.Code

		return row
	}

	events := []any{}
	for _, e := range set.features {
		var probe exporter.FeatureEvent

		probe.Value = e.Value

		value := e.Value
		if !exporter.WithinClientBounds(&probe) {
			value = overBoundsDump
		}

		events = append(events, zzFeature{
			"feature", e.Kind, e.ContextKind, e.UserKey, e.CreationDate, e.Key, e.Variation, value, e.Default,
			e.Version, e.Source, bounded(e.Metadata),
		})
	}

	for _, e := range set.tracking {
		events = append(events, zzTracking{
			"tracking", e.Kind, e.ContextKind, e.UserKey, e.CreationDate, e.Key, bounded(e.EvaluationContext),
			bounded(e.TrackingDetails),
		})
	}

	ingested := int(got.Body.IngestedContentCount)
	row.Ingested, row.Dropped, row.Events = &ingested, &set.dropped, &events

	return row
}

// bounded is the member, or the mark of one that the collector did not build because the queue refuses the event
// whatever it holds there.
func bounded(member map[string]any) any {
	var probe exporter.FeatureEvent

	probe.Metadata = member
	if !exporter.WithinBounds(&probe) {
		return overBoundsDump
	}

	return member
}
