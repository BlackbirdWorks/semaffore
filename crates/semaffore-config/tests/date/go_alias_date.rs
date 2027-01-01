//! Aliases and dates as the Go readers take them. Each expected result was taken from a run of semaphore's reader on
//! the same text (`flagspec.UnmarshalFlags`, `flagsource.DecodeSetFile`, `bootstrap.Parse`).

use rstest::rstest;

/// No list or an empty list reads as no keys. A null or empty entry refuses the file, as in semaphore.
#[rstest]
#[case::no_api_keys("name: x\n", Some(vec![]))]
#[case::nothing_after_the_key("apiKeys:\n", Some(vec![]))]
#[case::null("apiKeys: null\n", Some(vec![]))]
#[case::a_tilde("apiKeys: ~\n", Some(vec![]))]
#[case::an_empty_list("apiKeys: []\n", Some(vec![]))]
#[case::one_key("apiKeys: [a]\n", Some(vec!["a"]))]
#[case::a_tilde_entry("apiKeys: [~]\n", None)]
#[case::a_null_entry("apiKeys: [null]\n", None)]
#[case::a_null_entry_and_a_comma("apiKeys: [null,]\n", None)]
#[case::an_empty_block_entry("apiKeys:\n  -\n", None)]
#[case::a_tagged_null_entry("apiKeys: [!!null \"\"]\n", None)]
#[case::an_empty_text_entry("apiKeys: [\"\"]\n", None)]
#[case::a_null_before_a_key("apiKeys: [~, a]\n", None)]
#[case::a_null_after_a_key("apiKeys: [a, ~]\n", None)]
fn the_forms_of_api_keys_and_the_keys_they_give(
    #[case] input: &str,
    #[case] want: Option<Vec<&str>>,
) {
    let got = semaffore_config::SetFile::from_yaml(input).map(|file| {
        file.api_keys
            .iter()
            .map(|key| key.expose().to_owned())
            .collect::<Vec<_>>()
    });
    let want = want.map(|keys| keys.into_iter().map(str::to_owned).collect());
    assert_eq!(got.ok(), want);
}

const BOOTSTRAP: &str = "version: 2\nconnections:\n  c: {type: file, path: /d}\nflagSets:\n  sources: [{connection: c, prefix: p/}]\n";

/// The keys of the enrichment and the text of each value, or `None` for a file that is refused.
fn enrichment(block: &str) -> Option<String> {
    let text = format!("{BOOTSTRAP}evaluation:\n  contextEnrichment: {block}\n");
    let file = semaffore_testhelpers::bootstrap(&text).ok()?;
    let entries: Vec<String> = file
        .evaluation
        .context_enrichment
        .iter()
        .map(|(key, value)| format!("{key}={}", value.as_str().unwrap_or("?")))
        .collect();
    Some(entries.join(" "))
}

#[rstest]
#[case::a_number("{1: a}", Some("1=a"))]
#[case::a_hex_number_keeps_its_text("{0x10: a}", Some("0x10=a"))]
#[case::a_fraction("{1.5: a}", Some("1.5=a"))]
#[case::a_bool("{true: a}", Some("true=a"))]
#[case::a_date("{2024-01-01: a}", Some("2024-01-01=a"))]
#[case::a_tag_of_the_file("{!own k: a}", Some("k=a"))]
#[case::a_quoted_null_is_a_key("{\"~\": a}", Some("~=a"))]
#[case::the_value_of_a_null_key_is_checked("{~: 2024-01-01}", None)]
fn a_key_of_a_free_form_map_is_taken_as_in_semaphore(
    #[case] input: &str,
    #[case] want: Option<&str>,
) {
    assert_eq!(enrichment(input).as_deref(), want);
}

/// The first look at the file, which only picks out keys, takes what the typed reading takes.
#[rstest]
#[case::headers_of_an_exporter_with_no_adapter(
    "exporters:\n  w: {kind: webhook, endpointUrl: {fromEnv: U}, headers: {1: {fromEnv: U}}}\n"
)]
#[case::meta_of_a_notifier(
    "notifiers:\n  n: {kind: webhook, endpointUrl: {fromEnv: U}, meta: {1: a}}\n"
)]
fn a_key_that_is_not_text_does_not_stop_the_first_look(#[case] input: &str) {
    let read = semaffore_testhelpers::bootstrap(&format!("{BOOTSTRAP}{input}"));
    assert!(read.is_ok(), "{read:?}");
}
