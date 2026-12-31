//! Aliases and dates as the Go readers take them. Each expected result was taken from a run of semaphore's reader on
//! the same text (`flagspec.UnmarshalFlags`, `flagsource.DecodeSetFile`, `bootstrap.Parse`).

#![cfg(test)]

use rstest::rstest;
use semaffore_config::ConfigError;
use semaffore_testhelpers::set_file_from_yaml;

fn aliases(count: usize) -> String {
    vec!["*x"; count].join(", ")
}

#[rstest]
#[case::of_400_aliases_of_a_list("list", 400, true)]
#[case::of_60_000_aliases_of_a_list("list", 60_000, true)]
#[case::of_80_000_aliases_of_a_list("list", 80_000, false)]
#[case::of_99_000_aliases_of_a_number("number", 99_000, true)]
#[case::of_500_keys_that_are_aliases("keys", 500, true)]
#[case::of_100_000_keys_that_are_aliases("keys", 100_000, true)]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the unsafe code is in semaffore-yaml, which Miri tests; runs in normal CI"
)]
fn aliases_count_against_the_ratio_as_in_semaphore(
    #[case] kind: &str,
    #[case] count: usize,
    #[case] want: bool,
) {
    let flags = |value: &str| {
        let text = format!(
            "f:\n  variations:\n    a: &x {value}\n    b: [{}]\n  defaultRule: {{variation: a}}\n",
            aliases(count)
        );
        semaffore_testhelpers::flags(&text).is_ok()
    };
    let got = match kind {
        "list" => flags("[1,2,3,4,5,6,7,8,9]"),
        "number" => flags("1"),
        _ => set_file_from_yaml(&format!("name: a\napiKeys: [&x k, {}]\n", aliases(count))).is_ok(),
    };
    assert_eq!(got, want);
}

const DISABLED: &str = "{disable: &d true, variation: a}, &r {disable: *d, variation: a}";
const SHARES: &str = "&r {percentage: {a: &n 0, b: *n, c: 100}}";
const KEYS: &str = "{&k variation : a}, &r {*k : a}";

/// Each pair of rows stands on the two sides of the count where semaphore starts to refuse: one decode too many or too
/// few for each use of the anchored rule moves it.
#[rstest]
#[case::an_aliased_bool_under_the_ratio(DISABLED, 132_000, true)]
#[case::an_aliased_bool_over_it(DISABLED, 134_000, false)]
#[case::an_aliased_float_under_the_ratio(SHARES, 66_000, true)]
#[case::an_aliased_float_over_it(SHARES, 67_000, false)]
#[case::an_aliased_key_under_the_ratio(KEYS, 232_000, true)]
#[case::an_aliased_key_over_it(KEYS, 234_000, false)]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the unsafe code is in semaffore-yaml, which Miri tests; runs in normal CI"
)]
fn a_rule_used_through_aliases_counts_as_in_semaphore(
    #[case] rules: &str,
    #[case] count: usize,
    #[case] want: bool,
) {
    let text = format!(
        "f:\n  variations: {{a: 1, b: 2, c: 3}}\n  targeting: [{rules}, {}]\n  defaultRule: {{variation: a}}\n",
        vec!["*r"; count].join(", ")
    );
    assert_eq!(semaffore_testhelpers::flags(&text).is_ok(), want);
}

const FILE: &str = "type: file";
const S3: &str = "type: s3, bucket: b, region: r";

#[rstest]
#[case::a_path(FILE, "path: /tmp", true)]
#[case::a_date_as_a_path(FILE, "path: 2024-01-01", false)]
#[case::a_tagged_date_as_a_path(FILE, "path: !!timestamp 2024-01-01", false)]
#[case::a_date_as_text(FILE, "path: !!str 2024-01-01", true)]
#[case::a_quoted_date(FILE, "path: '2024-01-01'", true)]
#[case::a_date_in_a_client_block(S3, "client: {appID: 2024-01-01}", false)]
fn a_date_of_the_bootstrap_file_is_no_string(
    #[case] connection: &str,
    #[case] keys: &str,
    #[case] want: bool,
) {
    let text = format!(
        "version: 2\nconnections:\n  c: {{{connection}, {keys}}}\nflags:\n  sources:\n    - {{connection: c, key: a.yaml}}\n"
    );
    assert_eq!(semaffore_testhelpers::bootstrap(&text).is_ok(), want);
}

#[rstest]
fn a_date_as_the_cache_dir_is_refused() {
    let cache = "version: 2\ncacheDir: 2024-01-01\nconnections:\n  c: {type: file, path: /tmp}\nflags:\n  sources:\n    - {connection: c, key: a.yaml}\n";
    let got = semaffore_testhelpers::bootstrap(cache);
    assert!(matches!(got, Err(ConfigError::Yaml(_))), "{got:?}");
}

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
    let got = set_file_from_yaml(input).map(|file| {
        file.api_keys
            .iter()
            .map(|key| key.expose().to_owned())
            .collect::<Vec<_>>()
    });
    let want = want.map(|keys| keys.into_iter().map(str::to_owned).collect());
    assert_eq!(got.ok(), want);
}

/// A file with a repeated key and a bad `apiKeys` or `public` value: which of the two semaphore v1.15.0 names
/// (`DecodeSetFile`). `yaml.v3` sees a repeated key of the file itself before it reads a field; one further down does
/// not stop the reading, or is never read, so the fault of the key settings is the answer.
#[rstest]
#[case::in_an_unknown_field("x: {a: 1, a: 2}\napiKeys: [~]\n", true)]
#[case::in_an_unknown_field_public("x: {a: 1, a: 2}\npublic: 3\n", true)]
#[case::in_an_entry_before("flags: [{key: a, key: b}]\napiKeys: [~]\n", true)]
#[case::in_an_entry_after("apiKeys: [~]\nflags: [{key: a, key: b}]\n", true)]
#[case::flags_as_a_map("flags: {a: 1, a: 2}\napiKeys: [~]\n", true)]
#[case::of_the_file_before("name: a\nname: b\napiKeys: [~]\n", false)]
#[case::of_the_file_after("apiKeys: [~]\nname: a\nname: b\n", false)]
#[case::apikeys_itself("apiKeys: [a]\napiKeys: [~]\n", false)]
fn a_repeated_key_and_a_bad_key_setting_give_the_fault_that_semaphore_names(
    #[case] input: &str,
    #[case] keys: bool,
) {
    let got = set_file_from_yaml(input);
    assert!(got.is_err(), "the file is refused");
    assert_eq!(
        matches!(got, Err(ConfigError::SetFileKeys { .. })),
        keys,
        "{got:?}"
    );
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
#[case::a_null_key_is_left_out("{~: a, b: c}", Some("b=c"))]
#[case::a_quoted_null_is_a_key("{\"~\": a}", Some("~=a"))]
#[case::the_value_of_a_null_key_is_checked("{~: 2024-01-01}", None)]
#[case::a_number_and_its_text("{1: a, \"1\": b}", None)]
#[case::a_number_inside_a_value("{m: {1: a}}", None)]
fn a_key_of_a_free_form_map_is_taken_as_in_semaphore(
    #[case] input: &str,
    #[case] want: Option<&str>,
) {
    assert_eq!(enrichment(input).as_deref(), want);
}

#[rstest]
#[case::a_date("{since: 2024-01-01}", None)]
#[case::a_date_and_time("{since: 2024-01-01T10:00:00Z}", None)]
#[case::a_date_and_time_with_a_run_of_spaces("{since: 2024-01-01   10:00:00}", None)]
#[case::a_tagged_date("{since: !!timestamp 2024-01-01}", None)]
#[case::a_date_in_a_list("{m: [2024-01-01]}", None)]
#[case::a_date_in_a_map("{m: {d: 2024-01-01}}", None)]
#[case::a_quoted_date("{since: \"2024-01-01\"}", Some("since=2024-01-01"))]
#[case::a_date_tagged_as_text("{since: !!str 2024-01-01}", Some("since=2024-01-01"))]
fn a_date_in_the_enrichment_is_refused_as_in_semaphore(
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
