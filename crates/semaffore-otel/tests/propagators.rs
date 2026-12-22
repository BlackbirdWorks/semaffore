//! Tests for `OTEL_PROPAGATORS` parsing and trace context extraction.
#![cfg(test)]

use opentelemetry::propagation::{Extractor, TextMapPropagator};
use opentelemetry::trace::TraceContextExt;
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

#[test]
fn propagator_fields_match_go_autoprop() {
    struct Case {
        name: &'static str,
        spec: Option<&'static str>,
        want: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "unset defaults to W3C tracecontext and baggage",
            spec: None,
            want: &["baggage", "traceparent", "tracestate"],
        },
        Case {
            name: "empty defaults to W3C tracecontext and baggage",
            spec: Some(""),
            want: &["baggage", "traceparent", "tracestate"],
        },
        Case {
            name: "tracecontext only",
            spec: Some("tracecontext"),
            want: &["traceparent", "tracestate"],
        },
        Case {
            name: "b3 single header",
            spec: Some("b3"),
            want: &["b3"],
        },
        Case {
            name: "b3multi headers",
            spec: Some("b3multi"),
            want: &["x-b3-flags", "x-b3-sampled", "x-b3-spanid", "x-b3-traceid"],
        },
        Case {
            name: "tracecontext, baggage, and b3multi",
            spec: Some("tracecontext,baggage,b3multi"),
            want: &[
                "baggage",
                "traceparent",
                "tracestate",
                "x-b3-flags",
                "x-b3-sampled",
                "x-b3-spanid",
                "x-b3-traceid",
            ],
        },
        Case {
            name: "none produces no fields",
            spec: Some("none"),
            want: &[],
        },
        Case {
            name: "unknown propagator skipped while known kept",
            spec: Some("b3,unknown_prop"),
            want: &["b3"],
        },
        Case {
            name: "case and whitespace insensitive with dedup",
            spec: Some(" B3 , BAGGAGE , b3 "),
            want: &["b3", "baggage"],
        },
    ];
    for case in cases {
        let got = propagator_fields(case.spec);
        let want: Vec<String> = case.want.iter().map(|s| (*s).to_owned()).collect();
        assert_eq!(got, want, "{}", case.name);
    }
}

#[test]
fn propagator_extracts_trace_context_for_each_format() {
    struct Case<'a> {
        name: &'static str,
        spec: Option<&'static str>,
        headers: Vec<(&'a str, &'a str)>,
        want_valid: bool,
    }
    let w3c = format!("00-{TRACE_ID}-{SPAN_ID}-01");
    let b3_single = format!("{TRACE_ID}-{SPAN_ID}-1");
    let cases = [
        Case {
            name: "default extracts W3C traceparent",
            spec: None,
            headers: vec![("traceparent", &w3c)],
            want_valid: true,
        },
        Case {
            name: "b3 extracts single header",
            spec: Some("b3"),
            headers: vec![("b3", &b3_single)],
            want_valid: true,
        },
        Case {
            name: "b3multi extracts multi headers",
            spec: Some("b3multi"),
            headers: vec![
                ("x-b3-traceid", TRACE_ID),
                ("x-b3-spanid", SPAN_ID),
                ("x-b3-sampled", "1"),
            ],
            want_valid: true,
        },
        Case {
            name: "none ignores traceparent",
            spec: Some("none"),
            headers: vec![("traceparent", &w3c)],
            want_valid: false,
        },
    ];
    for case in cases {
        let prop = build_propagator(case.spec);
        let cx = prop.extract(&MapCarrier(&case.headers));
        let sc = cx.span().span_context().clone();
        assert_eq!(sc.is_valid(), case.want_valid, "{}", case.name);
        if case.want_valid {
            assert_eq!(sc.trace_id().to_string(), TRACE_ID, "{}", case.name);
            assert_eq!(sc.span_id().to_string(), SPAN_ID, "{}", case.name);
        }
    }
}
