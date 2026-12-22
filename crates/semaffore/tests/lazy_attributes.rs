//! An attribute that costs work to build is built only while the span records: a sampler that dropped the trace leaves a
//! span that does not (Go guards its attribute work with `IsRecording`).
#![cfg(test)]

use std::sync::Arc;

use opentelemetry_sdk::trace::InMemorySpanExporter;
use semaffore_config::Sampler;
use semaffore_core::trace::{Attr, Component, SharedTracer, SpanKind};
use semaffore_otel::{OtelTracer, Settings};

#[test]
fn a_lazy_attribute_is_built_only_while_the_span_records() {
    struct Case {
        name: &'static str,
        sampler: Sampler,
        want_built: bool,
        want_on: bool,
    }
    let cases = [
        Case {
            name: "sampled",
            sampler: Sampler::AlwaysOn,
            want_built: true,
            want_on: true,
        },
        Case {
            name: "dropped by the sampler",
            sampler: Sampler::AlwaysOff,
            want_built: false,
            want_on: false,
        },
    ];
    for case in cases {
        let exporter = InMemorySpanExporter::default();
        let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
            &Settings {
                endpoint: None,
                service_name: None,
                sampler: Some(case.sampler),
                skip_paths: Vec::new(),
                trusted_caller: false,
                version: "test".to_owned(),
                ca_pem: None,
                variables: semaffore_otel::Variables::default(),
            },
            exporter,
        ));
        let root = tracer.background(Component::FlagSource, "poll");
        let mut child = root.trace().child("work", SpanKind::Internal);
        let mut built = false;
        child.set_with("probe", || {
            built = true;
            Attr::Int(1)
        });
        assert_eq!(built, case.want_built, "{}: built", case.name);
        assert_eq!(child.is_on(), case.want_on, "{}: recording", case.name);
    }
}
