//! A YAML reading error shows the position and the key, never a value of the document (it may be a secret).

use rstest::rstest;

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
