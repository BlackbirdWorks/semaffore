//! Property and regression tests for `parse_headers`, `parse_resource_attributes`, and `build_propagator`.
#![cfg(test)]

use std::collections::BTreeMap;

use opentelemetry::Key;
use opentelemetry::propagation::TextMapPropagator;
use semaffore_otel::{
    Variables, build_propagator, build_resource, header_names, parse_headers,
    parse_resource_attributes, propagator_fields,
};

fn vars(pairs: &[(&str, &str)]) -> Variables {
    Variables::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

#[test]
fn parser_regressions() {
    struct HeaderCase {
        name: &'static str,
        raw: &'static str,
        want: &'static [(&'static str, &'static str)],
    }
    struct AttrCase {
        name: &'static str,
        raw: &'static str,
        want: &'static [(&'static str, &'static str)],
    }
    struct PropCase {
        name: &'static str,
        spec: Option<&'static str>,
        want: &'static [&'static str],
    }
    let header_cases = [
        HeaderCase {
            name: "empty and malformed entries skipped",
            raw: " , =val, noequals, k = v ",
            want: &[("k", "v")],
        },
        HeaderCase {
            name: "duplicate header keys keep last value",
            raw: "x-team=first, x-team=second",
            want: &[("x-team", "second")],
        },
        HeaderCase {
            name: "multibyte utf8 value preserved",
            raw: "x-note=héllo%20wörld",
            want: &[("x-note", "héllo%20wörld")],
        },
    ];
    for case in header_cases {
        let got = parse_headers(case.raw);
        let want: BTreeMap<String, String> = case
            .want
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        assert_eq!(got, want, "{}", case.name);
        let got_names = header_names(&vars(&[("OTEL_EXPORTER_OTLP_HEADERS", case.raw)]));
        let want_names: Vec<String> = want.keys().cloned().collect();
        assert_eq!(got_names, want_names, "{}: header_names", case.name);
    }

    let attr_cases = [
        AttrCase {
            name: "percent-encoded space and empty entries",
            raw: "team=core%20api, , =ignored, bare",
            want: &[("team", "core api")],
        },
        AttrCase {
            name: "truncated and invalid percent escapes do not panic",
            raw: "a=%, b=%2, c=%ZZ, d=ok%2Fpath",
            want: &[("a", "%"), ("b", "%2"), ("c", "%ZZ"), ("d", "ok/path")],
        },
        AttrCase {
            name: "duplicate keys preserved in order and UTF-8 accepted",
            raw: "env=dev, env=prod, label=café",
            want: &[("env", "dev"), ("env", "prod"), ("label", "café")],
        },
    ];
    for case in attr_cases {
        let got = parse_resource_attributes(case.raw);
        let want: Vec<(String, String)> = case
            .want
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        assert_eq!(got, want, "{}", case.name);
    }

    let prop_cases = [
        PropCase {
            name: "none disables propagators",
            spec: Some("none"),
            want: &[],
        },
        PropCase {
            name: "mixed case, spaces, duplicates, and unknown ignored",
            spec: Some(" B3 , b3, unknown , TRACECONTEXT , "),
            want: &["b3", "traceparent", "tracestate"],
        },
        PropCase {
            name: "empty defaults to w3c tracecontext and baggage",
            spec: Some("   "),
            want: &["baggage", "traceparent", "tracestate"],
        },
    ];
    for case in prop_cases {
        let got = propagator_fields(case.spec);
        let want: Vec<String> = case.want.iter().map(|s| (*s).to_owned()).collect();
        assert_eq!(got, want, "{}", case.name);
    }
}

fn check_headers(raw: &str) -> Result<(), proptest::test_runner::TestCaseError> {
    let first = parse_headers(raw);
    let second = parse_headers(raw);
    proptest::prop_assert_eq!(&first, &second);
    for key in first.keys() {
        proptest::prop_assert!(!key.is_empty());
        proptest::prop_assert_eq!(key.as_str(), key.trim());
    }
    let names = header_names(&vars(&[("OTEL_EXPORTER_OTLP_HEADERS", raw)]));
    let expected: Vec<String> = first.keys().cloned().collect();
    proptest::prop_assert_eq!(names, expected);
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
