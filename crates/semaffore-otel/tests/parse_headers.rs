//! `parse_headers` and `export_headers`, and the invariants of `parse_resource_attributes`.
#![cfg(test)]

use rstest::rstest;
use std::collections::BTreeMap;

use opentelemetry::Key;
use semaffore_otel::{Variables, build_resource, parse_resource_attributes};

fn vars(pairs: &[(&str, &str)]) -> Variables {
    Variables::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

#[rstest]
#[case::empty_and_malformed_entries_skipped(" , =val, noequals, k = v ", &[("k", "v")])]
#[case::duplicate_header_keys_keep_last_value("x-team=first, x-team=second", &[("x-team", "second")])]
#[case::multibyte_utf8_value_preserved("x-note=héllo%20wörld", &[("x-note", "héllo%20wörld")])]
fn parse_headers(#[case] raw: &str, #[case] want: &[(&str, &str)]) {
    let want: BTreeMap<String, String> = want
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    assert_eq!(semaffore_otel::parse_headers(raw), want);
}

#[rstest]
#[case::percent_encoded_space_and_empty_entries("team=core%20api, , =ignored, bare", &[("team", "core api")])]
#[case::truncated_and_invalid_percent_escapes_do_not_panic("a=%, b=%2, c=%ZZ, d=ok%2Fpath", &[("a", "%"), ("b", "%2"), ("c", "%ZZ"), ("d", "ok/path")])]
#[case::duplicate_keys_preserved_in_order_and_utf_8_accepted("env=dev, env=prod, label=café", &[("env", "dev"), ("env", "prod"), ("label", "café")])]
fn parse_resource_attributes_regressions(#[case] raw: &str, #[case] want: &[(&str, &str)]) {
    let want: Vec<(String, String)> = want
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    assert_eq!(parse_resource_attributes(raw), want);
}

const GENERAL: &str = "OTEL_EXPORTER_OTLP_HEADERS";
const TRACES: &str = "OTEL_EXPORTER_OTLP_TRACES_HEADERS";

#[rstest]
#[case::nothing_set("TRACES", &[], &[])]
#[case::the_general_variable("TRACES", &[(GENERAL, "x-team=core")], &[("x-team", "core")])]
#[case::the_signal_replaces_the_general(
    "TRACES", &[(GENERAL, "x-team=core"), (TRACES, "x-env=dev")], &[("x-env", "dev")]
)]
#[case::another_signal_keeps_the_general(
    "METRICS", &[(GENERAL, "x-team=core"), (TRACES, "x-env=dev")], &[("x-team", "core")]
)]
#[case::an_empty_signal_variable_is_not_set(
    "TRACES", &[(GENERAL, "x-team=core"), (TRACES, "")], &[("x-team", "core")]
)]
fn export_headers(
    #[case] signal: &str,
    #[case] pairs: &[(&str, &str)],
    #[case] want: &[(&str, &str)],
) {
    let want: BTreeMap<String, String> = want
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    assert_eq!(semaffore_otel::export_headers(signal, &vars(pairs)), want);
}

fn check_headers(raw: &str) -> Result<(), proptest::test_runner::TestCaseError> {
    let first = semaffore_otel::parse_headers(raw);
    let second = semaffore_otel::parse_headers(raw);
    proptest::prop_assert_eq!(&first, &second);
    for key in first.keys() {
        proptest::prop_assert!(!key.is_empty());
        proptest::prop_assert_eq!(key.as_str(), key.trim());
    }
    Ok(())
}

proptest::proptest! {
    #[test]
    fn parse_headers_and_names_hold_invariants(
        raw in ".*",
        structured in "[a-zA-Z0-9_=, %.-]{0,80}",
    ) {
        check_headers(&raw)?;
        check_headers(&structured)?;
    }

    #[test]
    fn parse_resource_attributes_and_build_resource_hold_invariants(
        raw in ".*",
        encoded in "[a-zA-Z0-9=%_, ./:-]{0,80}",
    ) {
        for input in [&raw, &encoded] {
            let first = parse_resource_attributes(input);
            let second = parse_resource_attributes(input);
            proptest::prop_assert_eq!(&first, &second);
            for (key, _) in &first {
                proptest::prop_assert!(!key.is_empty());
                proptest::prop_assert_eq!(key.as_str(), key.trim());
            }
            let res = build_resource(None, "1.0.0", &vars(&[("OTEL_RESOURCE_ATTRIBUTES", input)]));
            let service = res
                .get(&Key::from_static_str("service.name"))
                .map_or_default(|val| val.to_string());
            proptest::prop_assert!(!service.is_empty());
        }
    }
}
