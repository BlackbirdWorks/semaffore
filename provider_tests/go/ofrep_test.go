package integrationtests_test

import (
	jsonv2 "encoding/json/v2"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/open-feature/go-sdk-contrib/providers/ofrep"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	ofrepDomain     = "ofrep-scenarios"
	ofrepScenarios  = "../ofrep-scenarios"
	ofrepDefaultStr = "the-default"
	ofrepDefaultNum = -1
)

const (
	ofrepString = "string"
	ofrepInt    = "int"
	ofrepFloat  = "float"
	ofrepObject = "object"
	ofrepBool   = "bool"
)

// ofrepScenario is one entry of ofrep-scenarios/scenarios.json. The bulk fields of the file are not used: the Go
// provider evaluates one flag per call and has no bulk call.
type ofrepScenario struct {
	Context        map[string]any `json:"context"`
	Body           map[string]any `json:"body"`
	Metadata       map[string]any `json:"metadata"`
	Name           string         `json:"name"`
	Flag           string         `json:"flag"`
	Bulk           string         `json:"bulk"`
	Source         string         `json:"source"`
	Basis          string         `json:"basis"`
	AbsentMetadata []string       `json:"absentMetadata"`
	Absent         []string       `json:"absent"`
	Status         int            `json:"status"`
}

// ofrepDetails is what the OpenFeature Go SDK surfaces of an evaluation, whatever its type.
type ofrepDetails struct {
	metadata  openfeature.FlagMetadata
	value     any
	variant   string
	reason    openfeature.Reason
	errorCode openfeature.ErrorCode
}

func loadOFREPScenarios(t *testing.T) []ofrepScenario {
	t.Helper()

	raw, err := os.ReadFile(filepath.Join(ofrepScenarios, "scenarios.json"))
	require.NoError(t, err)

	// a field the runner does not know is an error: it would be skipped without anybody noticing
	var file struct {
		Description string          `json:"description"`
		Scenarios   []ofrepScenario `json:"scenarios"`
	}

	require.NoError(t, jsonv2.Unmarshal(raw, &file, jsonv2.RejectUnknownMembers(true)))
	require.NotEmpty(t, file.Scenarios)

	return file.Scenarios
}

// ofrepEvaluationContext builds the OpenFeature context of a scenario: a non-empty string targeting key is the
// targeting key, every other entry is an attribute. The SDK leaves an empty targeting key out of the request, but sends
// an attribute of that name, so an empty one (and one that is not a string) is sent as the scenario has it.
func ofrepEvaluationContext(scenarioCtx map[string]any) openfeature.EvaluationContext {
	attrs := map[string]any{}
	targetingKey := ""

	for key, value := range scenarioCtx {
		if text, isString := value.(string); isString && key == "targetingKey" && text != "" {
			targetingKey = text

			continue
		}

		attrs[key] = value
	}

	return openfeature.NewEvaluationContext(targetingKey, attrs)
}

func detailsOf(value any, details *openfeature.EvaluationDetails) ofrepDetails {
	return ofrepDetails{
		metadata:  details.FlagMetadata,
		value:     value,
		variant:   details.Variant,
		reason:    details.Reason,
		errorCode: details.ErrorCode,
	}
}

// evaluateOFREP evaluates the flag of the scenario through the client, with a default that differs from the expected
// value, and returns what the SDK surfaces and that default.
func evaluateOFREP(t *testing.T, client *openfeature.Client, scen *ofrepScenario) (ofrepDetails, any) {
	t.Helper()

	ctx := ofrepEvaluationContext(scen.Context)

	switch ofrepKind(scen) {
	case ofrepInt:
		got, _ := client.IntValueDetails(t.Context(), scen.Flag, ofrepDefaultNum, ctx)

		return detailsOf(got.Value, &got.EvaluationDetails), int64(ofrepDefaultNum)
	case ofrepFloat:
		got, _ := client.FloatValueDetails(t.Context(), scen.Flag, ofrepDefaultNum, ctx)

		return detailsOf(got.Value, &got.EvaluationDetails), float64(ofrepDefaultNum)
	case ofrepObject:
		fallback := map[string]any{"default": true}
		got, _ := client.ObjectValueDetails(t.Context(), scen.Flag, fallback, ctx)

		return detailsOf(got.Value, &got.EvaluationDetails), fallback
	case ofrepString:
		got, _ := client.StringValueDetails(t.Context(), scen.Flag, ofrepDefaultStr, ctx)

		return detailsOf(got.Value, &got.EvaluationDetails), ofrepDefaultStr
	default:
		// the default is the opposite of the expected value, so a value that comes from the default fails
		wantTrue, _ := scen.Body["value"].(bool)
		fallback := !wantTrue
		got, _ := client.BooleanValueDetails(t.Context(), scen.Flag, fallback, ctx)

		return detailsOf(got.Value, &got.EvaluationDetails), fallback
	}
}

// ofrepKind is the type the scenario is evaluated as: the type of its value, and for an answer with no value the type
// its flag key names (a string for disabled_string, a boolean otherwise).
func ofrepKind(scen *ofrepScenario) string {
	switch scen.Body["value"].(type) {
	case nil:
		if strings.HasSuffix(scen.Flag, "_string") {
			return ofrepString
		}

		return ofrepBool
	case string:
		return ofrepString
	case float64:
		if strings.HasSuffix(scen.Flag, "_integer") {
			return ofrepInt
		}

		return ofrepFloat
	case bool:
		return ofrepBool
	default:
		return ofrepObject
	}
}

// wantOFREP is what the scenario expects through the SDK: an error answer gives the default value, reason ERROR and
// the error code; an answer with no value (a disabled flag) gives the default value with the reason and variant of
// the answer; otherwise the answer itself. A JSON number is a float64, the SDK int type of an integer flag is int64.
func wantOFREP(scen *ofrepScenario, fallback any) ofrepDetails {
	body := scen.Body

	if code, isErr := body["errorCode"].(string); isErr {
		return ofrepDetails{value: fallback, reason: openfeature.ErrorReason, errorCode: openfeature.ErrorCode(code)}
	}

	variant, _ := body["variant"].(string)
	reason, _ := body["reason"].(string)

	value, hasValue := body["value"]
	if !hasValue {
		return ofrepDetails{value: fallback, variant: variant, reason: openfeature.Reason(reason)}
	}

	if number, isNumber := value.(float64); isNumber && strings.HasSuffix(scen.Flag, "_integer") {
		value = int64(number)
	}

	return ofrepDetails{value: value, variant: variant, reason: openfeature.Reason(reason)}
}

func TestOFREPProviderScenarios(t *testing.T) {
	t.Parallel()

	flags, err := os.ReadFile(filepath.Join(ofrepScenarios, "flags.yaml"))
	require.NoError(t, err)

	baseURL := startOFREPRelay(t, string(flags))
	key := ofrepKey(t)
	provider := ofrep.NewProvider(baseURL, ofrep.WithHeaderProvider(func() (string, string) {
		return "X-API-Key", key
	}))

	require.NoError(t, openfeature.SetNamedProviderAndWait(ofrepDomain, provider))

	client := openfeature.NewClient(ofrepDomain)
	scenarios := loadOFREPScenarios(t)

	var ran atomic.Int32

	// the parent finishes after its parallel subtests: every scenario of the file ran
	t.Cleanup(func() { assert.Equal(t, len(scenarios), int(ran.Load()), "scenarios run") })

	for _, scen := range scenarios {
		t.Run(scen.Name, func(t *testing.T) {
			t.Parallel()

			ran.Add(1)

			got, fallback := evaluateOFREP(t, client, &scen)
			want := wantOFREP(&scen, fallback)

			assert.Equal(t, want.value, got.value, "value")
			assert.Equal(t, want.variant, got.variant, "variant")
			assert.Equal(t, want.reason, got.reason, "reason")
			assert.Equal(t, want.errorCode, got.errorCode, "error code")

			// The SDK keeps the boolean, string and number entries of the metadata and drops objects, arrays and null.
			for key, wantValue := range scen.Metadata {
				assert.Equal(t, wantValue, got.metadata[key], "metadata %s", key)
			}

			// as in the conformance suite, a scenario without metadata does not check it
			if len(scen.Metadata) > 0 {
				for _, key := range scen.AbsentMetadata {
					assert.NotContains(t, got.metadata, key, "metadata %s", key)
				}
			}
		})
	}
}

// The scenario "rollout with an empty targeting key" answers as the one without a key: only the request tells them apart.
func TestOFREPEmptyTargetingKeyIsSent(t *testing.T) {
	t.Parallel()

	bodies := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)

		bodies <- string(body)

		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(server.Close)

	const domain = "ofrep-empty-targeting-key"

	require.NoError(t, openfeature.SetNamedProviderAndWait(domain, ofrep.NewProvider(server.URL)))

	_, _ = openfeature.NewClient(domain).BooleanValueDetails(t.Context(), "flag", false,
		ofrepEvaluationContext(map[string]any{"targetingKey": ""}))

	assert.JSONEq(t, `{"context":{"targetingKey":""}}`, <-bodies)
}
