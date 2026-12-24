//! Tests for instrumentation scopes, background span links, exception events, and HTTP duration metrics.
#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use opentelemetry::trace::{SpanId, SpanKind, Status};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SpanData};
use semaffore_config::Sampler;
use semaffore_core::ratelimit::Elapsed;
use semaffore_core::trace::{
    Component, ServerStart, SpanEnd, SpanKind as CoreKind, SpanLink, Tracer,
};
use semaffore_otel::{OtelTracer, Settings, Variables};

const SERVER_SCOPE: &str = "github.com/blackbirdworks/huma-middleware/middleware/tracing";

#[derive(Default)]
struct ManualClock(AtomicU64);

impl ManualClock {
    fn advance(&self, by: Duration) {
        let nanos = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
        self.0.fetch_add(nanos, Ordering::SeqCst);
    }
}

impl Elapsed for ManualClock {
    fn elapsed(&self) -> Duration {
        Duration::from_nanos(self.0.load(Ordering::SeqCst))
    }
}

fn settings(sampler: Option<Sampler>) -> Settings {
    Settings {
        endpoint: None,
        service_name: None,
        sampler,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: Variables::default(),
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
        traceparent: None,
        tracestate: None,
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
    assert_eq!(
        scopes.get("POST /ofrep/v1/evaluate/flags/{flagKey}"),
        Some(&SERVER_SCOPE)
    );
    assert_eq!(scopes.get("flagEvaluation"), Some(&"semaphore"));
    assert_eq!(scopes.get("flagsource poll"), Some(&"semaphore"));
    assert_eq!(scopes.get("exporter flush"), Some(&"semaphore"));
    assert_eq!(scopes.get("segments snapshot refresh"), Some(&"semaphore"));
}

#[test]
fn background_linked_records_root_span_with_request_link() {
    struct Case {
        name: &'static str,
        with_link: bool,
    }
    let cases = [
        Case {
            name: "linked to triggering request",
            with_link: true,
        },
        Case {
            name: "empty links slice",
            with_link: false,
        },
    ];
    for case in cases {
        let exporter = InMemorySpanExporter::default();
        let tracer = OtelTracer::with_simple_exporter(&settings(None), exporter.clone());
        let mut req = tracer.server(&start_request("POST", None, "/ofrep/v1/evaluate/flags"));
        let link = req.trace().link().expect("valid request span link");
        assert_eq!(req.link(), Some(link), "{}", case.name);
        let links: Vec<SpanLink> = if case.with_link {
            vec![link]
        } else {
            Vec::new()
        };
        let bg = tracer.background_linked(Component::FlagSource, "poll", &links);
        drop(bg);
        req.finish(SpanEnd {
            status: Some(200),
            ..SpanEnd::default()
        });

        let spans = exporter.get_finished_spans().unwrap();
        let bg_span = spans
            .iter()
            .find(|s| s.name == "flagsource poll")
            .expect("background span exported");
        let req_span = spans
            .iter()
            .find(|s| s.name == "POST")
            .expect("request span exported");
        assert_eq!(bg_span.parent_span_id, SpanId::INVALID, "{}", case.name);
        assert_eq!(bg_span.span_kind, SpanKind::Internal, "{}", case.name);
        assert_ne!(
            bg_span.span_context.trace_id(),
            req_span.span_context.trace_id(),
            "{}",
            case.name
        );
        if case.with_link {
            assert_eq!(bg_span.links.links.len(), 1, "{}", case.name);
            let got = &bg_span.links.links[0].span_context;
            assert_eq!(
                got.trace_id(),
                req_span.span_context.trace_id(),
                "{}",
                case.name
            );
            assert_eq!(
                got.span_id(),
                req_span.span_context.span_id(),
                "{}",
                case.name
            );
        } else {
            assert!(bg_span.links.links.is_empty(), "{}", case.name);
        }
    }
}

#[test]
fn span_link_rejects_zero_ids() {
    assert!(SpanLink::new([0; 16], [1; 8], 1).is_none());
    assert!(SpanLink::new([1; 16], [0; 8], 1).is_none());
    let link = SpanLink::new([2; 16], [3; 8], 0x01).expect("non-zero IDs are valid");
    assert_eq!(link.trace_id(), [2; 16]);
    assert_eq!(link.span_id(), [3; 8]);
    assert_eq!(link.trace_flags(), 0x01);
}

#[test]
fn record_exception_emits_event_only_when_recording() {
    struct Case {
        name: &'static str,
        sampler: Sampler,
        want_spans: usize,
    }
    let cases = [
        Case {
            name: "recording span keeps exception event",
            sampler: Sampler::ParentbasedAlwaysOn,
            want_spans: 1,
        },
        Case {
            name: "unsampled span drops exception event",
            sampler: Sampler::ParentbasedAlwaysOff,
            want_spans: 0,
        },
    ];
    for case in cases {
        let exporter = InMemorySpanExporter::default();
        let tracer =
            OtelTracer::with_simple_exporter(&settings(Some(case.sampler)), exporter.clone());
        let mut span = tracer.background(Component::Exporter, "flush");
        span.record_exception("panic", "panic recovered in background work");
        span.fail("flush failed");
        span.finish(SpanEnd::default());
        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), case.want_spans, "{}", case.name);
        if case.want_spans == 1 {
            let s = &spans[0];
            assert_eq!(s.status, Status::error("flush failed"), "{}", case.name);
            assert_eq!(s.events.events.len(), 1, "{}", case.name);
            let event = &s.events.events[0];
            assert_eq!(event.name, "exception", "{}", case.name);
            let attrs: BTreeMap<String, String> = event
                .attributes
                .iter()
                .map(|kv| (kv.key.as_str().to_owned(), kv.value.to_string()))
                .collect();
            assert_eq!(
                attrs.get("exception.type").map(String::as_str),
                Some("panic"),
                "{}",
                case.name
            );
            assert_eq!(
                attrs.get("exception.message").map(String::as_str),
                Some("panic recovered in background work"),
                "{}",
                case.name
            );
            assert_eq!(
                span_attrs(s).get("semaphore.component").map(String::as_str),
                Some("exporter"),
                "{}",
                case.name
            );
        }
    }
}

fn collect_duration_points(
    metric_exporter: &InMemoryMetricExporter,
    case_name: &str,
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
                    panic!("{case_name}: expected f64 histogram");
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

#[test]
fn http_server_request_duration_metric_records_route_and_status() {
    struct Case {
        name: &'static str,
        method: &'static str,
        route: Option<&'static str>,
        path: &'static str,
        status: u16,
        elapsed: Duration,
        want_method: &'static str,
    }
    let cases = [
        Case {
            name: "200 matched OFREP route",
            method: "POST",
            route: Some("/ofrep/v1/evaluate/flags/{flagKey}"),
            path: "/ofrep/v1/evaluate/flags/secret-flag-name",
            status: 200,
            elapsed: Duration::from_millis(250),
            want_method: "POST",
        },
        Case {
            name: "500 unmatched route",
            method: "GET",
            route: None,
            path: "/boom",
            status: 500,
            elapsed: Duration::from_millis(125),
            want_method: "GET",
        },
        Case {
            name: "404 unmatched non-standard method",
            method: "PURGE",
            route: None,
            path: "/missing",
            status: 404,
            elapsed: Duration::from_millis(50),
            want_method: "_OTHER",
        },
    ];
    for case in cases {
        let span_exporter = InMemorySpanExporter::default();
        let metric_exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(metric_exporter.clone()).build();
        let meter_provider = SdkMeterProvider::builder().with_reader(reader).build();
        let clock = Arc::new(ManualClock::default());
        let tracer = OtelTracer::with_simple_exporter(&settings(None), span_exporter)
            .with_meter_provider(&meter_provider)
            .with_clock(Arc::<ManualClock>::clone(&clock));

        let mut span = tracer.server(&start_request(case.method, case.route, case.path));
        clock.advance(case.elapsed);
        span.finish(SpanEnd {
            status: Some(case.status),
            ..SpanEnd::default()
        });
        meter_provider.force_flush().unwrap();

        let found = collect_duration_points(&metric_exporter, case.name);
        assert_eq!(found.len(), 1, "{}", case.name);
        let (scope, count, sum, attrs) = &found[0];
        assert_eq!(scope, SERVER_SCOPE, "{}", case.name);
        assert_eq!(*count, 1, "{}", case.name);
        assert!(
            (*sum - case.elapsed.as_secs_f64()).abs() < 1e-9,
            "{}: sum={sum}",
            case.name
        );
        assert_eq!(
            attrs.get("http.request.method").map(String::as_str),
            Some(case.want_method),
            "{}",
            case.name
        );
        assert_eq!(
            attrs.get("http.route").map(String::as_str),
            case.route,
            "{}",
            case.name
        );
        assert_eq!(
            attrs.get("http.response.status_code").map(String::as_str),
            Some(case.status.to_string().as_str()),
            "{}",
            case.name
        );
        assert_eq!(attrs.get("error.type"), None, "{}", case.name);
        assert_eq!(
            attrs.get("network.protocol.name").map(String::as_str),
            Some("http"),
            "{}",
            case.name
        );
        assert!(
            !attrs.values().any(|v| v.contains("secret-flag-name")),
            "{}: raw flag key leaked into metric attributes",
            case.name
        );
        let _ = meter_provider.shutdown();
    }
}

/// semaphore: the scheme of the span and of the metric is that of the connection, the span leaves the default port of
/// the scheme out, and the metric has no server address or port (the relay configures no server name).
#[test]
fn the_url_scheme_follows_the_connection_and_the_metric_names_no_server() {
    struct Case {
        name: &'static str,
        tls: bool,
        host: &'static str,
        want_scheme: &'static str,
        want_port: Option<&'static str>,
    }
    let cases = [
        Case {
            name: "cleartext, its default port",
            tls: false,
            host: "relay.local:80",
            want_scheme: "http",
            want_port: None,
        },
        Case {
            name: "cleartext, the TLS port",
            tls: false,
            host: "relay.local:443",
            want_scheme: "http",
            want_port: Some("443"),
        },
        Case {
            name: "TLS, its default port",
            tls: true,
            host: "relay.local:443",
            want_scheme: "https",
            want_port: None,
        },
        Case {
            name: "TLS, the cleartext port",
            tls: true,
            host: "relay.local:80",
            want_scheme: "https",
            want_port: Some("80"),
        },
    ];
    for case in cases {
        let span_exporter = InMemorySpanExporter::default();
        let metric_exporter = InMemoryMetricExporter::default();
        let reader = PeriodicReader::builder(metric_exporter.clone()).build();
        let meter_provider = SdkMeterProvider::builder().with_reader(reader).build();
        let tracer = OtelTracer::with_simple_exporter(&settings(None), span_exporter.clone())
            .with_meter_provider(&meter_provider);

        let mut span = tracer.server(&ServerStart {
            host: case.host,
            tls: case.tls,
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
            span.get("url.scheme").map(String::as_str),
            Some(case.want_scheme),
            "{}",
            case.name
        );
        assert_eq!(
            span.get("server.port").map(String::as_str),
            case.want_port,
            "{}",
            case.name
        );
        let found = collect_duration_points(&metric_exporter, case.name);
        let want = attr_map(
            [
                ("http.request.method", "GET"),
                ("url.scheme", case.want_scheme),
                ("network.protocol.name", "http"),
                ("network.protocol.version", "1.1"),
                ("http.route", "/info"),
                ("http.response.status_code", "200"),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned())),
        );
        assert_eq!(found[0].3, want, "{}", case.name);
        let _ = meter_provider.shutdown();
    }
}
