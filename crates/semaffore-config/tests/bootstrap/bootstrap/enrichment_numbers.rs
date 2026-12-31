//! `evaluation.contextEnrichment` takes a number that JSON can hold; semaphore refuses the rest at the start.

use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides};

/// What a load says of a file with this enrichment, `None` when it takes it.
fn refusal(enrichment: &str) -> Option<String> {
    let yaml = format!(
        "version: 2\nconnections:\n  c: {{type: file, path: .}}\nflags: {{sources: [{{connection: c, key: f.yaml}}]}}\nevaluation: {{contextEnrichment: {enrichment}}}\n"
    );
    Bootstrap::from_yaml_with(&yaml, &Overrides::default())
        .err()
        .map(|why| why.to_string())
}

const REASON: &str = "expected a number that JSON can hold";

#[rstest]
#[case::a_number("{limit: 1.5}", None)]
#[case::a_text_that_reads_like_one("{limit: '.inf'}", None)]
#[case::infinity("{limit: .inf}", Some("limit"))]
#[case::minus_infinity("{limit: -.inf}", Some("limit"))]
#[case::not_a_number("{limit: .nan}", Some("limit"))]
#[case::in_a_mapping("{plan: {limit: .inf}}", Some("plan.limit"))]
#[case::in_a_list("{limits: [1, .nan]}", Some("limits[1]"))]
fn from_yaml_with_an_enrichment_number_is_one_that_json_holds(
    #[case] enrichment: &str,
    #[case] refused_at: Option<&str>,
) {
    let want = refused_at.map(|at| format!("evaluation.contextEnrichment.{at}: {REASON}"));
    assert_eq!(refusal(enrichment), want);
}
