//! Tests for `OTEL_PROPAGATORS` parsing and trace context extraction.
#![cfg(test)]

use opentelemetry::propagation::{Extractor, TextMapPropagator};
use opentelemetry::trace::TraceContextExt;
use rstest::rstest;
use semaffore_otel::{build_propagator, propagator_fields};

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
fn propagator_fields_match_go_autoprop(#[case] spec: Option<&str>, #[case] want: &[&str]) {
    assert_eq!(propagator_fields(spec), want);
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
fn propagator_extracts_trace_context_for_each_format(
    #[case] spec: Option<&str>,
    #[case] headers: &[(&str, &str)],
    #[case] valid: bool,
) {
    let cx = build_propagator(spec).extract(&MapCarrier(headers));
    let sc = cx.span().span_context().clone();
    assert_eq!(sc.is_valid(), valid);
    if valid {
        assert_eq!(
            (sc.trace_id().to_string(), sc.span_id().to_string()),
            (TRACE_ID.to_owned(), SPAN_ID.to_owned())
        );
    }
}
