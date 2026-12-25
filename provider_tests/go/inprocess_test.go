// What the GO Feature Flag provider answers in process where it differs from remote mode. Every difference here is made
// by the provider's own evaluator and messages: the same suite gives the same answers in process against the Go relay
// of semaphore. A difference that is not listed fails the case, and so does a listed one that no longer shows.
package integrationtests_test

import (
	"fmt"
	"maps"
	"testing"

	gofeatureflag "github.com/open-feature/go-sdk-contrib/providers/go-feature-flag/pkg"
	"github.com/open-feature/go-sdk/openfeature"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// the refusals of the flag configuration route, as the provider words them
	refusedUnauthorized = `request failed with status 401 Unauthorized: {"message":"Unauthorized"}`
	refusedNoKey        = `request failed with status 401 Unauthorized: {"message":"missing value in request header"}`
)

type evaluationMode struct {
	name       string
	evaluation gofeatureflag.EvaluationType
}

func evaluationModes() []evaluationMode {
	return []evaluationMode{
		{name: "remote", evaluation: gofeatureflag.EvaluationTypeRemote},
		{name: "inprocess", evaluation: gofeatureflag.EvaluationTypeInProcess},
	}
}

// otherAnswer is the answer of a boolean case whose value differs in process.
type otherAnswer struct {
	variant string
	reason  openfeature.Reason
	value   bool
}

// otherAnswers are the cases whose value, variant or reason differ in process, by the name of the case.
//
// Both are the flag boolean_semver_targeting_match, `version ge 10.0.0-10`: the rule evaluator in the provider matches
// neither version, so the default rule answers. The relay sends the query as it is written in the flag file.
func otherAnswers() map[string]otherAnswer {
	fallsToDefault := otherAnswer{value: false, variant: "False", reason: openfeature.DefaultReason}
	semver := "TestProvider_rules_semverEvaluation/inprocess/"

	return map[string]otherAnswer{
		semver + "should_resolve_with_TARGETING_MATCH_reason_for_valid_semver_match":        fallsToDefault,
		semver + "should_resolve_flag_with_TARGETING_MATCH_reason_for_invalid_semver_match": fallsToDefault,
	}
}

// inProcess is the answer in process of a case that answers want in remote mode.
//
// The provider leaves gofeatureflag_cacheable out of the metadata, and words the errors itself. The cases of
// otherAnswers also differ in the value, the variant or the reason.
func inProcess[T any](
	t *testing.T, want openfeature.GenericEvaluationDetails[T],
) openfeature.GenericEvaluationDetails[T] {
	t.Helper()

	want.FlagMetadata = maps.Clone(want.FlagMetadata)
	delete(want.FlagMetadata, cacheableMetadataKey)

	switch want.ErrorCode {
	case openfeature.FlagNotFoundCode:
		want.ErrorMessage = want.FlagKey
	case openfeature.TypeMismatchCode:
		want.ErrorMessage = "wrong variation used for flag " + want.FlagKey
	}

	if other, listed := otherAnswers()[t.Name()]; listed {
		value, boolean := any(&want.Value).(*bool)
		require.True(t, boolean, "a listed case is a boolean one")
		require.False(t, *value == other.value && want.Variant == other.variant && want.Reason == other.reason,
			"the listed answer is the remote one: take the case off the list")

		*value, want.Variant, want.Reason = other.value, other.variant, other.reason
	}

	return want
}

// assertAnswer checks the answer and the error of an evaluation against what remote mode answers, in process with the
// listed differences.
func assertAnswer[T any](
	t *testing.T, mode evaluationMode, err error, want, got openfeature.GenericEvaluationDetails[T],
) {
	t.Helper()

	if mode.evaluation == gofeatureflag.EvaluationTypeInProcess {
		want = inProcess(t, want)
	}

	if want.ErrorCode == "" {
		require.NoError(t, err)
	} else {
		require.Error(t, err)
		assert.Equal(t, fmt.Sprintf("error code: %s: %s", want.ErrorCode, want.ErrorMessage), err.Error())
	}

	assert.Equal(t, want, got)
}

// A rule that names a segment: in process the provider gets the members written into the rule, and gives the value of
// the relay. For the default rule of a flag with rules the reason differs, as with semaphore: TARGETING_MATCH over HTTP.
func TestProvider_segmentRule(t *testing.T) {
	t.Parallel()

	const flag = "beta"

	relayURL := startOFREPRelay(t,
		"beta:\n  variations: {\"on\": true, \"off\": false}\n  targeting:\n"+
			"    - {query: 'targetingKey in segment(\"testers\")', variation: \"on\"}\n  defaultRule: {variation: \"off\"}\n",
		"apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: testers, members: [alice]}\n")

	tests := []struct {
		name      string
		user      string
		inProcess openfeature.Reason
		want      bool
	}{
		{name: "a member", user: "alice", want: true, inProcess: openfeature.TargetingMatchReason},
		{name: "not a member", user: "bob", want: false, inProcess: openfeature.DefaultReason},
	}

	for _, mode := range evaluationModes() {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()

			client := newClient(t, mode.evaluation, relayURL, ofrepKey)

			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					t.Parallel()

					got, err := client.BooleanValueDetails(t.Context(), flag, !tt.want,
						openfeature.NewEvaluationContext(tt.user, nil))

					require.NoError(t, err)
					assert.Equal(t, tt.want, got.Value)
					reason := openfeature.TargetingMatchReason
					if mode.evaluation == gofeatureflag.EvaluationTypeInProcess {
						reason = tt.inProcess
					}

					assert.Equal(t, reason, got.Reason)
				})
			}
		})
	}
}
