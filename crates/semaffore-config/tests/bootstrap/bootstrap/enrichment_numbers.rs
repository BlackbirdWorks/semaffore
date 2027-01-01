//! `evaluation.contextEnrichment` holds JSON values: a number that JSON can not hold reads as a null.

use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides};
use serde_json::{Value, json};

/// The enrichment of a file with this block.
fn read(enrichment: &str) -> Value {
    let yaml = format!(
        "version: 2\nconnections:\n  c: {{type: file, path: .}}\nflags: {{sources: [{{connection: c, key: f.yaml}}]}}\nevaluation: {{contextEnrichment: {enrichment}}}\n"
    );
    let file = Bootstrap::from_yaml_with(&yaml, &Overrides::default()).unwrap();
    serde_json::to_value(file.evaluation.context_enrichment).unwrap()
}

#[rstest]
#[case::a_number("{limit: 1.5}", json!({"limit": 1.5}))]
#[case::a_text_that_reads_like_infinity("{limit: '.inf'}", json!({"limit": ".inf"}))]
#[case::infinity("{limit: .inf}", json!({"limit": null}))]
#[case::not_a_number("{limits: [1, .nan]}", json!({"limits": [1, null]}))]
fn from_yaml_with_an_enrichment_number_is_one_that_json_holds(
    #[case] enrichment: &str,
    #[case] want: Value,
) {
    assert_eq!(read(enrichment), want);
}
