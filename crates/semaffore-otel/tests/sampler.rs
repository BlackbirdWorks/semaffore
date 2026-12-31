//! `SamplerChoice`: which sampler runs and what is told of it.

#![cfg(test)]

use rstest::rstest;
use semaffore_config::Sampler;
use semaffore_otel::SamplerChoice;

/// The name, the source and the configured text of a choice.
type Told = Option<(&'static str, &'static str, Option<&'static str>)>;

const ENV: &str = "environment";

#[rstest]
#[case::nothing_set(None, None, None, None)]
#[case::an_empty_variable(None, Some(""), None, None)]
#[case::the_file_wins(
    Some(Sampler::AlwaysOff), Some("always_on"), None,
    Some(("always_off", "bootstrap", None))
)]
#[case::the_variable_with_case_and_spaces(
    None, Some(" Always_On "), None, Some(("always_on", ENV, None))
)]
#[case::a_ratio(
    None, Some("traceidratio"), Some("0.25"), Some(("traceidratio(0.25)", ENV, None))
)]
#[case::a_small_ratio_as_go_writes_it(
    None, Some("traceidratio"), Some("0.00001"), Some(("traceidratio(1e-05)", ENV, None))
)]
#[case::a_ratio_out_of_range(
    None, Some("parentbased_traceidratio"), Some("2"),
    Some(("parentbased_traceidratio(1)", ENV, Some("parentbased_traceidratio(2)")))
)]
#[case::a_ratio_that_is_no_number(
    None, Some("traceidratio"), Some("half"),
    Some(("traceidratio(1)", ENV, Some("traceidratio(not a known value)")))
)]
#[case::a_sampler_that_is_not_run(
    None, Some("xray"), None, Some(("parentbased_always_on", ENV, Some("xray")))
)]
#[case::an_unknown_name_is_not_quoted(
    None, Some("sometimes"), None,
    Some(("parentbased_always_on", ENV, Some("not a known value")))
)]
fn resolve(
    #[case] file: Option<Sampler>,
    #[case] variable: Option<&str>,
    #[case] argument: Option<&str>,
    #[case] want: Told,
) {
    let choice = SamplerChoice::resolve(file, variable, argument);
    let told = choice
        .as_ref()
        .map(|c| (c.name.as_str(), c.source, c.configured.as_deref()));
    assert_eq!(told, want);
}

#[rstest]
#[case::always_on(Sampler::AlwaysOn, "AlwaysOn")]
#[case::always_off(Sampler::AlwaysOff, "AlwaysOff")]
#[case::ratio(Sampler::Traceidratio, "TraceIdRatioBased(0.5)")]
#[case::parent_always_on(Sampler::ParentbasedAlwaysOn, "ParentBased(AlwaysOn)")]
#[case::parent_always_off(Sampler::ParentbasedAlwaysOff, "ParentBased(AlwaysOff)")]
#[case::parent_ratio(
    Sampler::ParentbasedTraceidratio,
    "ParentBased(TraceIdRatioBased(0.5))"
)]
fn sdk(#[case] file: Sampler, #[case] want: &str) {
    let choice = SamplerChoice::resolve(Some(file), None, Some("0.5"));
    let sdk = choice.map(|c| format!("{:?}", c.sdk()));
    assert_eq!(sdk.as_deref(), Some(want));
}
