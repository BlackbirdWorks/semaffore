//! Property and regression tests for `parse_headers`, `parse_resource_attributes`, and `build_propagator`.
#![cfg(test)]

use rstest::rstest;
use std::collections::BTreeMap;

use opentelemetry::Key;
use opentelemetry::propagation::TextMapPropagator;
use semaffore_otel::{
    Variables, build_propagator, build_resource, parse_headers, parse_resource_attributes,
    propagator_fields,
};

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
fn parse_headers_regressions(#[case] raw: &str, #[case] want: &[(&str, &str)]) {
    let want: BTreeMap<String, String> = want
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    assert_eq!(parse_headers(raw), want);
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

#[rstest]
#[case::none_disables_propagators(Some("none"), &[])]
#[case::mixed_case_spaces_duplicates_and_unknown_ignored(Some(" B3 , b3, unknown , TRACECONTEXT , "), &["b3", "traceparent", "tracestate"])]
#[case::empty_defaults_to_w3c_tracecontext_and_baggage(Some("   "), &["baggage", "traceparent", "tracestate"])]
fn propagator_fields_regressions(#[case] spec: Option<&str>, #[case] want: &[&str]) {
    let want: Vec<String> = want.iter().map(|s| (*s).to_owned()).collect();
    assert_eq!(propagator_fields(spec), want);
}

fn check_headers(raw: &str) -> Result<(), proptest::test_runner::TestCaseError> {
    let first = parse_headers(raw);
    let second = parse_headers(raw);
    proptest::prop_assert_eq!(&first, &second);
    for key in first.keys() {
        proptest::prop_assert!(!key.is_empty());
        proptest::prop_assert_eq!(key.as_str(), key.trim());
    }
    Ok(())
}

fn check_propagator(spec: Option<&str>) -> Result<(), proptest::test_runner::TestCaseError> {
    let first = propagator_fields(spec);
    let second = propagator_fields(spec);
    proptest::prop_assert_eq!(&first, &second);
    let mut from_prop: Vec<String> = build_propagator(spec).fields().map(str::to_owned).collect();
    from_prop.sort();
    from_prop.dedup();
    proptest::prop_assert_eq!(first, from_prop);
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

    #[test]
    fn build_propagator_and_fields_hold_invariants(
        raw in proptest::option::of(".*"),
        tokens in proptest::collection::vec(
            proptest::sample::select(&[
                "tracecontext",
                "baggage",
                "b3",
                "b3multi",
                "none",
                "TRACECONTEXT",
                "B3",
                "unknown",
                "",
            ]),
            0..8,
        ),
        spaced in proptest::bool::ANY,
    ) {
        check_propagator(raw.as_deref())?;
        let sep = if spaced { " , " } else { "," };
        let joined = tokens.join(sep);
        check_propagator(Some(&joined))?;
    }
}
