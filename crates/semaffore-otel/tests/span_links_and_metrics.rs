//! Tests for instrumentation scopes, background span links, exception events, and HTTP duration metrics.
#![cfg(test)]

pub mod common;

use rstest::rstest;
use semaffore_testhelpers::ManualTicker;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::trace::{SpanId, SpanKind, Status};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SpanData};
use semaffore_config::Sampler;
use semaffore_core::{Component, ServerStart, SpanEnd, SpanKind as CoreKind, SpanLink, Tracer};
use semaffore_otel::{OtelTracer, Settings};

const SERVER_SCOPE: &str = "github.com/blackbirdworks/huma-middleware/middleware/tracing";

fn settings(sampler: Option<Sampler>) -> Settings {
    Settings {
        sampler,
        ..common::settings()
    }
}

fn start_request<'a>(
    method: &'a str,
    route: Option<&'static str>,
    path: &'a str,
) -> ServerStart<'a> {
    ServerStart {
        method,
        route,
        path,
        host: "relay.local",
        peer: None,
        client: None,
        user_agent: None,
        http_version: "1.1",
        tls: false,
        headers: &(),
    }
}

fn attr_map(attrs: impl Iterator<Item = (String, String)>) -> BTreeMap<String, String> {
    attrs.collect()
}

fn span_attrs(span: &SpanData) -> BTreeMap<String, String> {
    attr_map(
        span.attributes
            .iter()
            .map(|kv| (kv.key.as_str().to_owned(), kv.value.to_string())),
    )
}

#[test]
fn instrumentation_scopes_match_go_relay() {
    let exporter = InMemorySpanExporter::default();
    let tracer = OtelTracer::with_simple_exporter(&settings(None), exporter.clone());
    let mut server = tracer.server(&start_request(
        "POST",
        Some("/ofrep/v1/evaluate/flags/{flagKey}"),
        "/ofrep/v1/evaluate/flags/demo",
    ));
    let mut child = server.trace().child("flagEvaluation", CoreKind::Internal);
    child.ok();
    drop(child);
    server.finish(SpanEnd {
        status: Some(200),
        ..SpanEnd::default()
    });
    for (component, op) in [
        (Component::FlagSource, "poll"),
        (Component::Exporter, "flush"),
        (Component::Segments, "snapshot refresh"),
    ] {
        drop(tracer.background(component, op));
    }

    let spans = exporter.get_finished_spans().unwrap();
    let scopes: BTreeMap<&str, &str> = spans
        .iter()
        .map(|s| (s.name.as_ref(), s.instrumentation_scope.name()))
        .collect();
    let want = BTreeMap::from([
        ("POST /ofrep/v1/evaluate/flags/{flagKey}", SERVER_SCOPE),
        ("flagEvaluation", "semaphore"),
        ("flagsource poll", "semaphore"),
        ("exporter flush", "semaphore"),
        ("segments snapshot refresh", "semaphore"),
    ]);
    assert_eq!(scopes, want);
}

#[rstest]
#[case::linked_to_triggering_request(true)]
#[case::empty_links_slice(false)]
fn background_linked_records_root_span_with_request_link(#[case] with_link: bool) {
    let exporter = InMemorySpanExporter::default();
    let tracer = OtelTracer::with_simple_exporter(&settings(None), exporter.clone());
    let mut req = tracer.server(&start_request("POST", None, "/ofrep/v1/evaluate/flags"));
    let link = req.trace().link().expect("valid request span link");
    assert_eq!(req.link(), Some(link));
    let links: Vec<SpanLink> = with_link.then_some(link).into_iter().collect();
    drop(tracer.background_linked(Component::FlagSource, "poll", &links));
    req.finish(SpanEnd {
        status: Some(200),
        ..SpanEnd::default()
    });

    let spans = exporter.get_finished_spans().unwrap();
    let named = |name: &str| spans.iter().find(|s| s.name == name).expect("exported");
    let (bg, request) = (named("flagsource poll"), named("POST"));
    assert_eq!(bg.parent_span_id, SpanId::INVALID);
    assert_eq!(bg.span_kind, SpanKind::Internal);
    assert_ne!(bg.span_context.trace_id(), request.span_context.trace_id());
    let got: Vec<_> = bg
        .links
        .links
        .iter()
        .map(|link| (link.span_context.trace_id(), link.span_context.span_id()))
        .collect();
    let want: Vec<_> = with_link
        .then(|| {
            (
                request.span_context.trace_id(),
                request.span_context.span_id(),
            )
        })
        .into_iter()
        .collect();
    assert_eq!(got, want);
}

#[rstest]
#[case::a_zero_trace_id([0; 16], [1; 8])]
#[case::a_zero_span_id([1; 16], [0; 8])]
fn span_link_rejects_zero_ids(#[case] trace_id: [u8; 16], #[case] span_id: [u8; 8]) {
    assert!(SpanLink::new(trace_id, span_id, 1).is_none());
}

#[test]
fn span_link_keeps_non_zero_ids_and_flags() {
    let link = SpanLink::new([2; 16], [3; 8], 0x01).expect("non-zero IDs are valid");
    assert_eq!(link.trace_id(), [2; 16]);
    assert_eq!(link.span_id(), [3; 8]);
    assert_eq!(link.trace_flags(), 0x01);
}

#[rstest]
#[case::recording_span_keeps_exception_event(Sampler::ParentbasedAlwaysOn, 1)]
#[case::unsampled_span_drops_exception_event(Sampler::ParentbasedAlwaysOff, 0)]
fn record_exception_emits_event_only_when_recording(
    #[case] sampler: Sampler,
    #[case] want_spans: usize,
) {
    let exporter = InMemorySpanExporter::default();
    let tracer = OtelTracer::with_simple_exporter(&settings(Some(sampler)), exporter.clone());
    let mut span = tracer.background(Component::Exporter, "flush");
    span.record_exception("panic", "panic recovered in background work");
    span.fail("flush failed");
    span.finish(SpanEnd::default());
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), want_spans);
    for s in &spans {
        assert_eq!(s.status, Status::error("flush failed"));
        assert_eq!(s.events.events.len(), 1);
        let event = &s.events.events[0];
        assert_eq!(event.name, "exception");
        let attrs = attr_map(
            event
                .attributes
                .iter()
                .map(|kv| (kv.key.as_str().to_owned(), kv.value.to_string())),
        );
        let text = |key: &str| attrs.get(key).map(String::as_str);
        assert_eq!(
            (text("exception.type"), text("exception.message")),
            (Some("panic"), Some("panic recovered in background work"))
        );
        assert_eq!(
            span_attrs(s).get("semaphore.component").map(String::as_str),
            Some("exporter")
        );
    }
}

fn collect_duration_points(
    metric_exporter: &InMemoryMetricExporter,
) -> Vec<(String, u64, f64, BTreeMap<String, String>)> {
    let batches = metric_exporter.get_finished_metrics().unwrap();
    let mut found = Vec::new();
    for batch in &batches {
        for scope_metrics in batch.scope_metrics() {
            for metric in scope_metrics.metrics() {
                if metric.name() != "http.server.request.duration" {
                    continue;
                }
                let AggregatedMetrics::F64(MetricData::Histogram(hist)) = metric.data() else {
                    panic!("expected f64 histogram");
                };
                for point in hist.data_points() {
                    let attrs = attr_map(
                        point
                            .attributes()
                            .map(|kv| (kv.key.as_str().to_owned(), kv.value.to_string())),
                    );
                    found.push((
                        scope_metrics.scope().name().to_owned(),
                        point.count(),
                        point.sum(),
                        attrs,
                    ));
                }
            }
        }
    }
    found
}

#[rstest]
#[case::matched_ofrep_route_200(
    ("POST", Some("/ofrep/v1/evaluate/flags/{flagKey}"), "/ofrep/v1/evaluate/flags/secret-flag-name"),
    200,
    Duration::from_millis(250),
    "POST"
)]
#[case::unmatched_route_500(("GET", None, "/boom"), 500, Duration::from_millis(125), "GET")]
#[case::unmatched_non_standard_method_404(
    ("PURGE", None, "/missing"), 404, Duration::from_millis(50), "_OTHER"
)]
fn http_server_request_duration_metric_records_route_and_status(
    #[case] request: (&str, Option<&'static str>, &str),
    #[case] status: u16,
    #[case] elapsed: Duration,
    #[case] want_method: &str,
) {
    let (method, route, path) = request;
    let metric_exporter = InMemoryMetricExporter::default();
    let reader = PeriodicReader::builder(metric_exporter.clone()).build();
    let meter_provider = SdkMeterProvider::builder().with_reader(reader).build();
    let clock = Arc::new(ManualTicker::default());
    let tracer = OtelTracer::with_simple_exporter(&settings(None), InMemorySpanExporter::default())
        .with_meter_provider(&meter_provider)
        .with_clock(Arc::<ManualTicker>::clone(&clock));

    let mut span = tracer.server(&start_request(method, route, path));
    clock.advance(elapsed);
    span.finish(SpanEnd {
        status: Some(status),
        ..SpanEnd::default()
    });
    meter_provider.force_flush().unwrap();

    let found = collect_duration_points(&metric_exporter);
    assert_eq!(found.len(), 1);
    let (scope, count, sum, attrs) = &found[0];
    assert_eq!((scope.as_str(), *count), (SERVER_SCOPE, 1));
    assert!((*sum - elapsed.as_secs_f64()).abs() < 1e-9, "sum={sum}");
    let text = |key: &str| attrs.get(key).map(String::as_str);
    assert_eq!(text("http.request.method"), Some(want_method));
    assert_eq!(text("http.route"), route);
    assert_eq!(
        text("http.response.status_code"),
        Some(status.to_string().as_str())
    );
    assert_eq!(text("error.type"), None);
    assert_eq!(text("network.protocol.name"), Some("http"));
    assert!(
        !attrs.values().any(|v| v.contains("secret-flag-name")),
        "raw flag key leaked into metric attributes"
    );
    let _ = meter_provider.shutdown();
}

/// semaphore: the scheme of the span and of the metric is that of the connection, the span leaves the default port of
/// the scheme out, and the metric has no server address or port (the relay configures no server name).
#[rstest]
#[case::cleartext_its_default_port(false, "relay.local:80", "http", None)]
#[case::cleartext_the_tls_port(false, "relay.local:443", "http", Some("443"))]
#[case::tls_its_default_port(true, "relay.local:443", "https", None)]
#[case::tls_the_cleartext_port(true, "relay.local:80", "https", Some("80"))]
fn the_url_scheme_follows_the_connection_and_the_metric_names_no_server(
    #[case] tls: bool,
    #[case] host: &str,
    #[case] scheme: &str,
    #[case] port: Option<&str>,
) {
    let span_exporter = InMemorySpanExporter::default();
    let metric_exporter = InMemoryMetricExporter::default();
    let reader = PeriodicReader::builder(metric_exporter.clone()).build();
    let meter_provider = SdkMeterProvider::builder().with_reader(reader).build();
    let tracer = OtelTracer::with_simple_exporter(&settings(None), span_exporter.clone())
        .with_meter_provider(&meter_provider);

    let mut span = tracer.server(&ServerStart {
        host,
        tls,
        ..start_request("GET", Some("/info"), "/info")
    });
    span.finish(SpanEnd {
        status: Some(200),
        ..SpanEnd::default()
    });
    meter_provider.force_flush().unwrap();

    let spans = span_exporter.get_finished_spans().unwrap();
    let span = span_attrs(&spans[0]);
    assert_eq!(
        (
            span.get("url.scheme").map(String::as_str),
            span.get("server.port").map(String::as_str)
        ),
        (Some(scheme), port)
    );
    let found = collect_duration_points(&metric_exporter);
    let want = attr_map(
        [
            ("http.request.method", "GET"),
            ("url.scheme", scheme),
            ("network.protocol.name", "http"),
            ("network.protocol.version", "1.1"),
            ("http.route", "/info"),
            ("http.response.status_code", "200"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned())),
    );
    assert_eq!(found[0].3, want);
    let _ = meter_provider.shutdown();
}
