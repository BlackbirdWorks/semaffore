//! Tests for OTLP exporter headers, timeouts from `Variables`, and instrumentation scope name.
#![cfg(test)]

pub mod common;

use std::time::Duration;

use opentelemetry_sdk::trace::InMemorySpanExporter;
use rstest::rstest;
use semaffore_core::{Component, Tracer};
use semaffore_otel::{DEFAULT_EXPORT_TIMEOUT, OtelTracer, Settings, Variables};

fn vars(pairs: &[(&str, &str)]) -> Variables {
    Variables::read(|name| {
        pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| (*value).to_owned())
    })
}

fn settings(endpoint: Option<String>, variables: Variables) -> Settings {
    Settings {
        endpoint,
        variables,
        ..common::settings()
    }
}

#[rstest]
#[case::general_headers_sent_when_signal_header_unset(
    &[("OTEL_EXPORTER_OTLP_HEADERS", "x-team=general,x-env=dev")],
    &["x-team: general", "x-env: dev"],
    &[]
)]
#[case::signal_headers_override_general_headers(
    &[
        ("OTEL_EXPORTER_OTLP_HEADERS", "x-team=general"),
        ("OTEL_EXPORTER_OTLP_TRACES_HEADERS", "x-trace-key=signal"),
    ],
    &["x-trace-key: signal"],
    &["x-team:", "general"]
)]
fn otlp_headers_reach_collector_and_signal_headers_win(
    #[case] pairs: &[(&str, &str)],
    #[case] sent: &[&str],
    #[case] absent: &[&str],
) {
    let (endpoint, rx, handle) = common::collector("200 OK");
    let tracer = OtelTracer::otlp(&settings(Some(endpoint), vars(pairs))).unwrap();
    drop(tracer.background(Component::FlagSource, "poll"));
    tracer.shutdown(Duration::from_secs(5)).unwrap();
    let head = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    handle.join().unwrap();
    let lower = head.to_ascii_lowercase();
    for header in sent {
        assert!(lower.contains(header), "missing {header}");
    }
    for header in absent {
        assert!(!lower.contains(header), "general header leaked");
    }
}

#[rstest]
#[case::defaults_to_10s_when_unset(
    &[], DEFAULT_EXPORT_TIMEOUT, DEFAULT_EXPORT_TIMEOUT
)]
#[case::general_timeout_applies_to_both_signals(
    &[("OTEL_EXPORTER_OTLP_TIMEOUT", "2500")],
    Duration::from_millis(2500),
    Duration::from_millis(2500)
)]
#[case::signal_timeouts_override_general_timeout(
    &[
        ("OTEL_EXPORTER_OTLP_TIMEOUT", "5000"),
        ("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT", "150"),
        ("OTEL_EXPORTER_OTLP_METRICS_TIMEOUT", "400"),
    ],
    Duration::from_millis(150),
    Duration::from_millis(400)
)]
fn export_timeout_is_read_from_variables(
    #[case] pairs: &[(&str, &str)],
    #[case] traces: Duration,
    #[case] metrics_want: Duration,
) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let cfg = settings(Some("http://127.0.0.1:4318".to_owned()), vars(pairs));
    let tracer = OtelTracer::otlp(&cfg).unwrap();
    assert_eq!(tracer.export_timeout(), traces);
    let _ = tracer.shutdown(Duration::from_millis(50));

    let metrics = semaffore_otel::RuntimeMetrics::otlp(&cfg, rt.handle()).unwrap();
    assert_eq!(metrics.export_timeout(), metrics_want);
    let _ = metrics.shutdown(Duration::from_millis(50));
}

#[test]
fn instrumentation_scope_name_is_semaphore() {
    let exporter = InMemorySpanExporter::default();
    let tracer = OtelTracer::with_simple_exporter(&common::settings(), exporter.clone());
    drop(tracer.background(Component::FlagSource, "poll"));
    let spans = exporter.get_finished_spans().unwrap();
    let scopes: Vec<&str> = spans
        .iter()
        .map(|span| span.instrumentation_scope.name())
        .collect();
    assert_eq!(scopes, ["semaphore"]);
}
