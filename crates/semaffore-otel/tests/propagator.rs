//! Tests for `OTEL_PROPAGATORS` parsing and trace context extraction.
#![cfg(test)]

use opentelemetry::propagation::{Extractor, TextMapPropagator};
use opentelemetry::trace::TraceContextExt;
use rstest::rstest;

const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const SPAN_ID: &str = "00f067aa0ba902b7";

struct MapCarrier<'a>(&'a [(&'a str, &'a str)]);

impl Extractor for MapCarrier<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .map(|(_, v)| *v)
    }

    fn keys(&self) -> Vec<&str> {
        self.0.iter().map(|(k, _)| *k).collect()
    }
}

const W3C_FIELDS: &[&str] = &["baggage", "traceparent", "tracestate"];

#[rstest]
#[case::unset_defaults_to_w3c_tracecontext_and_baggage(None, W3C_FIELDS)]
#[case::empty_defaults_to_w3c_tracecontext_and_baggage(Some(""), W3C_FIELDS)]
#[case::tracecontext_only(Some("tracecontext"), &["traceparent", "tracestate"])]
#[case::b3_single_header(Some("b3"), &["b3"])]
#[case::b3multi_headers(
    Some("b3multi"),
    &["x-b3-flags", "x-b3-sampled", "x-b3-spanid", "x-b3-traceid"]
)]
#[case::tracecontext_baggage_and_b3multi(
    Some("tracecontext,baggage,b3multi"),
    &[
        "baggage", "traceparent", "tracestate", "x-b3-flags", "x-b3-sampled", "x-b3-spanid",
        "x-b3-traceid",
    ]
)]
#[case::none_produces_no_fields(Some("none"), &[])]
#[case::unknown_propagator_skipped_while_known_kept(Some("b3,unknown_prop"), &["b3"])]
#[case::case_and_whitespace_insensitive_with_dedup(Some(" B3 , BAGGAGE , b3 "), &["b3", "baggage"])]
#[case::none_disables_propagators(Some("none"), &[])]
#[case::mixed_case_spaces_duplicates_and_unknown_ignored(Some(" B3 , b3, unknown , TRACECONTEXT , "), &["b3", "traceparent", "tracestate"])]
#[case::empty_defaults_to_w3c_tracecontext_and_baggage(Some("   "), &["baggage", "traceparent", "tracestate"])]
fn propagator_fields(#[case] spec: Option<&str>, #[case] want: &[&str]) {
    assert_eq!(semaffore_otel::propagator_fields(spec), want);
}

const W3C: (&str, &str) = (
    "traceparent",
    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
);

#[rstest]
#[case::default_extracts_w3c_traceparent(None, &[W3C], true)]
#[case::b3_extracts_single_header(
    Some("b3"),
    &[("b3", "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1")],
    true
)]
#[case::b3multi_extracts_multi_headers(
    Some("b3multi"),
    &[("x-b3-traceid", TRACE_ID), ("x-b3-spanid", SPAN_ID), ("x-b3-sampled", "1")],
    true
)]
#[case::none_ignores_traceparent(Some("none"), &[W3C], false)]
fn build_propagator(
    #[case] spec: Option<&str>,
    #[case] headers: &[(&str, &str)],
    #[case] valid: bool,
) {
    let cx = semaffore_otel::build_propagator(spec).extract(&MapCarrier(headers));
    let sc = cx.span().span_context().clone();
    assert_eq!(sc.is_valid(), valid);
    if valid {
        assert_eq!(
            (sc.trace_id().to_string(), sc.span_id().to_string()),
            (TRACE_ID.to_owned(), SPAN_ID.to_owned())
        );
    }
}

#[rstest]
#[case::empty("", true)]
#[case::every_supported_name("tracecontext,baggage,b3,b3multi,none", true)]
#[case::case_and_spaces(" B3 , TraceContext ", true)]
#[case::jaeger("jaeger", false)]
#[case::one_unsupported_among_supported("b3,unknown_prop", false)]
fn supported_propagators(#[case] spec: &str, #[case] want: bool) {
    assert_eq!(semaffore_otel::supported_propagators(spec), want);
}

fn check_propagator(spec: Option<&str>) -> Result<(), proptest::test_runner::TestCaseError> {
    let first = semaffore_otel::propagator_fields(spec);
    let second = semaffore_otel::propagator_fields(spec);
    proptest::prop_assert_eq!(&first, &second);
    let mut from_prop: Vec<String> = semaffore_otel::build_propagator(spec)
        .fields()
        .map(str::to_owned)
        .collect();
    from_prop.sort();
    from_prop.dedup();
    proptest::prop_assert_eq!(first, from_prop);
    Ok(())
}

proptest::proptest! {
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
