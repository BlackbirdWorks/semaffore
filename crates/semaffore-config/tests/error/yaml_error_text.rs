//! A YAML reading error shows the position and the key, never a value of the document (it may be a secret).

use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides};

#[rstest]
#[case::a_plain_text_where_a_secret_reference_goes(
    "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:6379\"], password: {M}-plain-text}\n",
    "marker-plain-text"
)]
#[case::a_bad_variant(
    "version: 2\nobservability: {logging: {level: marker-level}}\n",
    "marker-level"
)]
#[case::a_bad_number("version: marker-version\n", "marker-version")]
#[case::a_value_with_the_words_that_precede_what_was_expected(
    "version: 'x, expected marker-words'\n",
    "marker-words"
)]
#[case::the_same_in_a_secret_reference(
    "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:6379\"], password: {Q}x, expected marker-words{Q}}\n",
    "marker-words"
)]
#[case::the_same_in_a_list_of_api_keys(
    "version: 2\nflags: {apiKeys: {Q}x, expected marker-words{Q}}\n",
    "marker-words"
)]
fn a_reading_error_holds_no_value_of_the_document(#[case] yaml: &str, #[case] value: &str) {
    // written apart, so that no line of this file holds a value beside a secret's key
    let yaml = yaml.replace("{M}", "marker").replace("{Q}", "'");
    let err = semaffore_testhelpers::bootstrap(&yaml).unwrap_err();
    for text in [err.to_string(), format!("{err:?}")] {
        assert!(!text.contains(value), "{text}");
        assert!(text.contains("line"), "{text}");
    }
}

#[rstest]
fn an_unknown_key_is_told_by_its_line() {
    let err = semaffore_testhelpers::bootstrap("version: 2\nzzUnknown: 1\n").unwrap_err();
    let told = err.to_string();
    assert!(
        told.contains("<name on line 2 column 1>") && !told.contains("zzUnknown"),
        "{told}"
    );
}

/// Below a free-form block neither the start nor a check names a key of the owner's data, and both keep the reason.
/// Where no such key stands on the way, the path is told whole.
#[rstest]
#[case::context_enrichment("version: 2\nevaluation: {contextEnrichment: {team: {ids: [a, ~]}}}\n", "yaml: evaluation.contextEnrichment.team: empty list entry at line 2 column 50", &[
                "yaml: evaluation.contextEnrichment.team: empty list entry at line 2 column 50",
            ])]
#[case::client_block("version: 2\nconnections: {control: {type: s3, bucket: b, client: {team: {ids: [a, ~]}}}}\n", "yaml: connections.control.client: empty list entry at line 2 column 71", &[
                "yaml: connections.control.client: empty list entry at line 2 column 71",
                "yaml: connections.control: missing field `region` at line 2 column 24",
            ])]
#[case::a_list_directly_under_context_enrichment("version: 2\nevaluation: {contextEnrichment: {ids: [a, ~]}}\n", "yaml: evaluation.contextEnrichment.ids[1]: empty list entry at line 2 column 43", &[
                "yaml: evaluation.contextEnrichment.ids[1]: empty list entry at line 2 column 43",
            ])]
fn a_bad_value_in_a_free_form_block_keeps_its_reason(
    #[case] text: &str,
    #[case] start: &str,
    #[case] check: &[&str],
) {
    let started = Bootstrap::from_yaml_with(text, &Overrides::default())
        .map(|_| ())
        .map_err(|error| error.to_string());
    assert_eq!(started, Err(start.to_owned()));
    let checked = Bootstrap::check_rules(text, &Overrides::default());
    assert_eq!(checked.rules, check);
}
