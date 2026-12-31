//! Tests for OTLP exporter headers, timeouts from `Variables`, and instrumentation scope name.

use std::time::Duration;

use opentelemetry_sdk::trace::InMemorySpanExporter;
use rstest::rstest;
use semaffore_core::{Component, Tracer};
use semaffore_otel::{DEFAULT_EXPORT_TIMEOUT, OtelTracer, Settings, Variables};

/// The header values of the header rows, base64.
const GENERAL: &str = "Z2VuZXJhbC1oZWFkZXItdmFs";
const SIGNAL: &str = "c2lnbmFsLWhlYWRlci12YWw=";

/// `text` with the header values in place of `{general}` and `{signal}`.
fn filled(text: &str) -> String {
    let decoded = |value| {
        let bytes = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, value);
        String::from_utf8(bytes.unwrap()).unwrap()
    };
    text.replace("{general}", &decoded(GENERAL))
        .replace("{signal}", &decoded(SIGNAL))
}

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
        ..crate::common::settings()
    }
}

#[rstest]
#[case::general_headers_sent_when_signal_header_unset(
    &[("OTEL_EXPORTER_OTLP_HEADERS", "x-team={general},x-env=dev")],
    &["x-team: {general}", "x-env: dev"],
    &[]
)]
#[case::signal_headers_override_general_headers(
    &[
        ("OTEL_EXPORTER_OTLP_HEADERS", "x-team={general}"),
        ("OTEL_EXPORTER_OTLP_TRACES_HEADERS", "x-trace-key={signal}"),
    ],
    &["x-trace-key: {signal}"],
    &["x-team:", "{general}"]
)]
fn otlp_headers_reach_collector_and_signal_headers_win(
    #[case] pairs: &[(&str, &str)],
    #[case] sent: &[&str],
    #[case] absent: &[&str],
) {
    let (endpoint, rx, handle) = crate::common::collector(crate::common::TRACES, "200 OK", "");
    let pairs: Vec<(&str, String)> = pairs.iter().map(|(k, v)| (*k, filled(v))).collect();
    let pairs: Vec<(&str, &str)> = pairs.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let tracer = OtelTracer::otlp(&settings(Some(endpoint), vars(&pairs))).unwrap();
    drop(tracer.background(Component::FlagSource, "poll"));
    tracer
        .shutdown(semaffore_testhelpers::test_timeout())
        .unwrap();
    let head = rx
        .recv_timeout(semaffore_testhelpers::test_timeout())
        .unwrap();
    handle.join().unwrap();
    let lower = head.to_ascii_lowercase();
    for header in sent {
        let header = filled(header).to_ascii_lowercase();
        assert!(lower.contains(&header), "missing {header}");
    }
    for header in absent {
        let header = filled(header).to_ascii_lowercase();
        assert!(!lower.contains(&header), "general header leaked");
    }
}

/// Another process of the machine may reach the port of the collector first: it is not read as the export.
#[rstest]
#[case::a_client_that_says_nothing("")]
#[case::a_client_of_another_protocol("*2\r\n$5\r\nhello\r\n$1\r\n3\r\n")]
#[case::a_request_to_another_server("POST /ofrep/v1/evaluate/flags/beta HTTP/1.1\r\n\r\n")]
fn a_stray_connection_is_not_read_as_the_export(#[case] bytes: &str) {
    let (endpoint, rx, handle) = crate::common::collector(crate::common::TRACES, "200 OK", "");
    let mut stray = std::net::TcpStream::connect(endpoint.trim_start_matches("http://")).unwrap();
    std::io::Write::write_all(&mut stray, bytes.as_bytes()).unwrap();
    let tracer = OtelTracer::otlp(&settings(Some(endpoint), vars(&[]))).unwrap();
    drop(tracer.background(Component::FlagSource, "poll"));
    tracer
        .shutdown(semaffore_testhelpers::test_timeout())
        .unwrap();
    let head = rx
        .recv_timeout(semaffore_testhelpers::test_timeout())
        .unwrap();
    handle.join().unwrap();
    assert_eq!(head.lines().next(), Some("POST /v1/traces HTTP/1.1"));
}

/// A header arrives exactly where `sends_header_value` says so.
#[rstest]
#[case::plain("{general}", true)]
#[case::an_encoded_space("{general}%20{signal}", true)]
#[case::an_encoded_line_break("a%0Ab", false)]
#[case::an_encoded_accented_character("%C3%A9", false)]
#[case::a_malformed_escape("%zz", true)]
#[case::a_malformed_escape_and_an_encoded_accent("%zz%C3%A9", true)]
#[case::an_escape_with_a_plus_sign("%+5", false)]
#[case::bytes_that_are_no_utf8("%FF", true)]
fn the_collector_gets_the_headers_that_are_counted(#[case] value: &str, #[case] arrives: bool) {
    let (endpoint, rx, handle) = crate::common::collector(crate::common::TRACES, "200 OK", "");
    let value = filled(value);
    let headers = format!("x-asked={value}");
    let pairs = [("OTEL_EXPORTER_OTLP_HEADERS", headers.as_str())];
    let tracer = OtelTracer::otlp(&settings(Some(endpoint), vars(&pairs))).unwrap();
    drop(tracer.background(Component::FlagSource, "poll"));
    tracer
        .shutdown(semaffore_testhelpers::test_timeout())
        .unwrap();
    let head = rx
        .recv_timeout(semaffore_testhelpers::test_timeout())
        .unwrap();
    handle.join().unwrap();
    let got = head.to_ascii_lowercase().contains("\r\nx-asked:");
    assert_eq!(
        (got, semaffore_otel::sends_header_value(&value)),
        (arrives, arrives)
    );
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
#[case::invalid_signal_timeout_falls_back_to_general(
    &[
        ("OTEL_EXPORTER_OTLP_TIMEOUT", "3000"),
        ("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT", "not-a-number"),
        ("OTEL_EXPORTER_OTLP_METRICS_TIMEOUT", "2s"),
    ],
    Duration::from_millis(3000),
    Duration::from_millis(3000)
)]
#[case::zero_signal_timeout_falls_back_to_general(
    &[
        ("OTEL_EXPORTER_OTLP_TIMEOUT", "1800"),
        ("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT", "0"),
        ("OTEL_EXPORTER_OTLP_METRICS_TIMEOUT", "0"),
    ],
    Duration::from_millis(1800),
    Duration::from_millis(1800)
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

#[rstest]
#[case::flag_source_background_span_uses_semaphore_scope(Component::FlagSource, "poll")]
#[case::exporter_background_span_uses_semaphore_scope(Component::Exporter, "flush")]
#[case::segments_background_span_uses_semaphore_scope(Component::Segments, "snapshot refresh")]
fn instrumentation_scope_name_is_semaphore(
    #[case] component: Component,
    #[case] work: &'static str,
) {
    let exporter = InMemorySpanExporter::default();
    let tracer =
        OtelTracer::with_simple_exporter(&settings(None, Variables::default()), exporter.clone());
    drop(tracer.background(component, work));
    let spans = exporter.get_finished_spans().unwrap();
    let scopes: Vec<&str> = spans
        .iter()
        .map(|span| span.instrumentation_scope.name())
        .collect();
    assert_eq!(scopes, ["semaphore"]);
}
