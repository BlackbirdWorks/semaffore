//! `OtelTracer`: one table per method, and the scopes of the spans of a request and its background work.

use rstest::rstest;
use semaffore_testhelpers::ManualTicker;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use opentelemetry::Key;
use opentelemetry::trace::{SpanId, SpanKind, Status};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, Metric, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SpanData, SpanExporter};
use semaffore_config::Sampler;
use semaffore_core::{
    Component, HeaderLookup, ServerStart, SpanEnd, SpanKind as CoreKind, SpanLink, Tracer,
};
use semaffore_otel::{OtelError, OtelTracer, Settings, ShutdownError};

const SERVER_SCOPE: &str = "github.com/blackbirdworks/huma-middleware/middleware/tracing";

fn settings(sampler: Option<Sampler>) -> Settings {
    Settings {
        sampler,
        ..crate::common::settings()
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

#[rstest]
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
fn background_linked(#[case] with_link: bool) {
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
fn span_link_rejects_zero_ids() {
    assert!(SpanLink::new([0; 16], [1; 8], 1).is_none());
    assert!(SpanLink::new([1; 16], [0; 8], 1).is_none());
    let link = SpanLink::new([2; 16], [3; 8], 0x01).expect("non-zero IDs are valid");
    assert_eq!(link.trace_id(), [2; 16]);
    assert_eq!(link.span_id(), [3; 8]);
    assert_eq!(link.trace_flags(), 0x01);
}

#[rstest]
#[case::recording_span_keeps_exception_event(Sampler::ParentbasedAlwaysOn, 1)]
#[case::unsampled_span_drops_exception_event(Sampler::ParentbasedAlwaysOff, 0)]
fn record_exception(#[case] sampler: Sampler, #[case] want_spans: usize) {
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
                push_duration_points(scope_metrics.scope().name(), metric, &mut found);
            }
        }
    }
    found
}

#[cfg(test)]
/// Adds the points of `metric` to `found`, when it is the request duration.
fn push_duration_points(
    scope: &str,
    metric: &Metric,
    found: &mut Vec<(String, u64, f64, BTreeMap<String, String>)>,
) {
    if metric.name() != "http.server.request.duration" {
        return;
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
        found.push((scope.to_owned(), point.count(), point.sum(), attrs));
    }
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
fn with_meter_provider(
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
fn with_meter_provider_scheme(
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

/// What an exporter was given: the names of the spans and the `service.name` of the resource.
#[derive(Debug, Default)]
struct Given {
    names: Vec<String>,
    service: Option<String>,
}

/// An exporter that notes what it gets, and fails its shutdown when told to.
#[derive(Debug, Clone, Default)]
struct Recording {
    given: Arc<Mutex<Given>>,
    stuck: bool,
}

impl Recording {
    fn names(&self) -> Vec<String> {
        let given = self.given.lock().unwrap_or_else(PoisonError::into_inner);
        given.names.clone()
    }

    fn service(&self) -> Option<String> {
        let given = self.given.lock().unwrap_or_else(PoisonError::into_inner);
        given.service.clone()
    }
}

impl SpanExporter for Recording {
    fn export(&self, batch: Vec<SpanData>) -> impl Future<Output = OTelSdkResult> + Send {
        let names = batch.into_iter().map(|span| span.name.into_owned());
        self.given
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .names
            .extend(names);
        std::future::ready(Ok(()))
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        if self.stuck {
            return Err(OTelSdkError::InternalFailure("stuck".to_owned()));
        }
        Ok(())
    }

    fn set_resource(&mut self, resource: &Resource) {
        let mut given = self.given.lock().unwrap_or_else(PoisonError::into_inner);
        given.service = resource
            .get(&Key::from_static_str("service.name"))
            .map(|value| value.to_string());
    }
}

#[rstest]
#[case::always_on(Sampler::AlwaysOn, &["flagsource poll"])]
#[case::always_off(Sampler::AlwaysOff, &[])]
fn with_exporter(#[case] sampler: Sampler, #[case] want: &[&str]) {
    let exporter = Recording::default();
    let tracer = OtelTracer::with_exporter(&settings(Some(sampler)), exporter.clone());
    drop(tracer.background(Component::FlagSource, "poll"));
    // the batch goes out at the shutdown at the latest
    tracer
        .shutdown(semaffore_testhelpers::test_timeout())
        .unwrap();
    assert_eq!(exporter.names(), want);
}

#[rstest]
#[case::the_default_service(None, "semaffore")]
#[case::the_service_of_the_settings(Some("relay"), "relay")]
fn with_simple_exporter(#[case] service: Option<&str>, #[case] want: &str) {
    let exporter = Recording::default();
    let tracer = OtelTracer::with_simple_exporter(
        &Settings {
            service_name: service.map(str::to_owned),
            ..settings(None)
        },
        exporter.clone(),
    );
    drop(tracer.background(Component::FlagSource, "poll"));
    // at once: no shutdown and no flush
    assert_eq!(exporter.names(), ["flagsource poll"]);
    assert_eq!(exporter.service().as_deref(), Some(want));
}

#[rstest]
#[case::a_clean_stop(false)]
#[case::a_failing_exporter(true)]
fn shutdown(#[case] stuck: bool) {
    let exporter = Recording {
        stuck,
        ..Recording::default()
    };
    let tracer = OtelTracer::with_simple_exporter(&settings(None), exporter);
    let stopped = tracer.shutdown(semaffore_testhelpers::test_timeout());
    assert_eq!(matches!(stopped, Err(ShutdownError::Provider(_))), stuck);
    assert_eq!(stopped.is_ok(), !stuck);
}

#[rstest]
#[case::before_the_request_does_not_count(Duration::from_secs(1), Duration::from_millis(250))]
#[case::nothing_before_the_request(Duration::ZERO, Duration::from_millis(750))]
fn with_clock(#[case] before: Duration, #[case] during: Duration) {
    let metric_exporter = InMemoryMetricExporter::default();
    let reader = PeriodicReader::builder(metric_exporter.clone()).build();
    let meter_provider = SdkMeterProvider::builder().with_reader(reader).build();
    let clock = Arc::new(ManualTicker::default());
    let tracer = OtelTracer::with_simple_exporter(&settings(None), InMemorySpanExporter::default())
        .with_meter_provider(&meter_provider)
        .with_clock(Arc::<ManualTicker>::clone(&clock));
    clock.advance(before);
    let span = tracer.server(&start_request("GET", None, "/x"));
    clock.advance(during);
    // a span that is dropped is finished
    drop(span);
    meter_provider.force_flush().unwrap();

    let sums: Vec<f64> = collect_duration_points(&metric_exporter)
        .iter()
        .map(|point| point.2)
        .collect();
    assert_eq!(sums, [during.as_secs_f64()]);
}

#[rstest]
#[case::trusted(true)]
#[case::not_trusted(false)]
fn trusted_caller(#[case] trusted: bool) {
    let tracer = OtelTracer::with_simple_exporter(
        &Settings {
            trusted_caller: trusted,
            ..settings(None)
        },
        InMemorySpanExporter::default(),
    );
    assert_eq!(tracer.trusted_caller(), trusted);
}

#[rstest]
#[case::an_exact_path("/health", true)]
#[case::an_exact_path_is_no_prefix("/health/live", false)]
#[case::under_a_prefix("/internal/a/b", true)]
#[case::the_prefix_itself("/internal/", true)]
#[case::short_of_the_prefix("/internal", false)]
#[case::another_path("/ofrep/v1/evaluate/flags", false)]
fn skips(#[case] path: &str, #[case] want: bool) {
    let tracer = OtelTracer::with_simple_exporter(
        &Settings {
            skip_paths: vec!["/health".to_owned(), "/internal/*".to_owned()],
            ..settings(None)
        },
        InMemorySpanExporter::default(),
    );
    assert_eq!(tracer.skips(path), want);
}

#[rstest]
#[case::a_route("POST", Some("/info"), "POST /info", "POST", None)]
#[case::no_route("GET", None, "GET", "GET", None)]
#[case::lower_case("get", Some("/info"), "GET /info", "GET", Some("get"))]
#[case::unknown_method_with_a_route("PURGE", Some("/info"), "HTTP /info", "_OTHER", Some("PURGE"))]
#[case::unknown_method_without_a_route("PURGE", None, "HTTP", "_OTHER", Some("PURGE"))]
fn server(
    #[case] method: &str,
    #[case] route: Option<&'static str>,
    #[case] name: &str,
    #[case] told: &str,
    #[case] original: Option<&str>,
) {
    let exporter = InMemorySpanExporter::default();
    let tracer = OtelTracer::with_simple_exporter(&settings(None), exporter.clone());
    drop(tracer.server(&start_request(method, route, "/p")));
    let spans = exporter.get_finished_spans().unwrap();
    let attrs = span_attrs(&spans[0]);
    let text = |key: &str| attrs.get(key).map(String::as_str);
    assert_eq!(
        (spans[0].name.as_ref(), &spans[0].span_kind),
        (name, &SpanKind::Server)
    );
    assert_eq!(
        (
            text("http.request.method"),
            text("http.request.method_original"),
            text("http.route")
        ),
        (Some(told), original, route)
    );
    assert_eq!(text("semaphore.work"), Some("request"));
}

#[rstest]
#[case::a_bracketed_address_with_a_port("[::1]:8080", "::1", Some("8080"))]
#[case::a_bracketed_address("[::1]", "::1", None)]
#[case::a_bare_address("::1", "::1", None)]
#[case::a_name_with_a_port("relay.local:8080", "relay.local", Some("8080"))]
#[case::a_port_that_is_no_number("relay.local:x", "relay.local:x", None)]
fn server_host(#[case] host: &str, #[case] address: &str, #[case] port: Option<&str>) {
    let exporter = InMemorySpanExporter::default();
    let tracer = OtelTracer::with_simple_exporter(&settings(None), exporter.clone());
    drop(tracer.server(&ServerStart {
        host,
        ..start_request("GET", None, "/p")
    }));
    let attrs = span_attrs(&exporter.get_finished_spans().unwrap()[0]);
    assert_eq!(
        (
            attrs.get("server.address").map(String::as_str),
            attrs.get("server.port").map(String::as_str)
        ),
        (Some(address), port)
    );
}

const CALLER_TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";

/// A request with a W3C `traceparent`, or none.
#[derive(Debug)]
struct Caller(bool);

impl HeaderLookup for Caller {
    fn header(&self, name: &str) -> Option<&str> {
        (self.0 && name == "traceparent")
            .then_some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    }
}

#[rstest]
#[case::a_trusted_caller_is_the_parent(true, true, true, 0)]
#[case::an_untrusted_caller_is_a_link(false, true, false, 1)]
#[case::no_header_to_link(false, false, false, 0)]
fn server_parent(
    #[case] trusted: bool,
    #[case] sends: bool,
    #[case] in_the_callers_trace: bool,
    #[case] links: usize,
) {
    let exporter = InMemorySpanExporter::default();
    let tracer = OtelTracer::with_simple_exporter(
        &Settings {
            trusted_caller: trusted,
            ..settings(None)
        },
        exporter.clone(),
    );
    let headers = Caller(sends);
    drop(tracer.server(&ServerStart {
        headers: &headers,
        ..start_request("GET", None, "/p")
    }));
    let spans = exporter.get_finished_spans().unwrap();
    let span = &spans[0];
    assert_eq!(
        span.span_context.trace_id().to_string() == CALLER_TRACE,
        in_the_callers_trace
    );
    assert_eq!(
        span.parent_span_id == SpanId::INVALID,
        !in_the_callers_trace
    );
    let linked: Vec<String> = span
        .links
        .links
        .iter()
        .map(|link| link.span_context.trace_id().to_string())
        .collect();
    assert_eq!(linked, vec![CALLER_TRACE; links]);
}

#[rstest]
fn a_dial_is_a_root_client_span() {
    let exporter = InMemorySpanExporter::default();
    let tracer = OtelTracer::with_simple_exporter(&settings(None), exporter.clone());
    drop(
        tracer
            .dial("valkey dial")
            .expect("the tracer records dials"),
    );
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(
        (
            spans[0].name.as_ref(),
            &spans[0].span_kind,
            spans[0].parent_span_id
        ),
        ("valkey dial", &SpanKind::Client, SpanId::INVALID)
    );
}

#[rstest]
#[case::flag_source(Component::FlagSource, "poll", "flagsource poll", "flagsource")]
#[case::exporter(Component::Exporter, "flush", "exporter flush", "exporter")]
#[case::segments(Component::Segments, "refresh", "segments refresh", "segments")]
fn background(
    #[case] component: Component,
    #[case] operation: &str,
    #[case] name: &str,
    #[case] told: &str,
) {
    let exporter = InMemorySpanExporter::default();
    let tracer = OtelTracer::with_simple_exporter(&settings(None), exporter.clone());
    drop(tracer.background(component, operation));
    let spans = exporter.get_finished_spans().unwrap();
    let attrs = span_attrs(&spans[0]);
    let text = |key: &str| attrs.get(key).map(String::as_str);
    assert_eq!(
        (
            spans[0].name.as_ref(),
            &spans[0].span_kind,
            spans[0].parent_span_id
        ),
        (name, &SpanKind::Internal, SpanId::INVALID)
    );
    assert_eq!(
        (text("semaphore.work"), text("semaphore.component")),
        (Some("background"), Some(told))
    );
}

#[rstest]
#[case::no_certificate(None, None)]
#[case::a_certificate_that_does_not_parse(
    Some("-----BEGIN CERTIFICATE-----\n!\n-----END CERTIFICATE-----\n"),
    Some(OtelError::Exporter("building the HTTP client failed".to_owned()))
)]
fn otlp(#[case] ca: Option<&str>, #[case] want: Option<OtelError>) {
    let built = OtelTracer::otlp(&Settings {
        endpoint: Some("http://127.0.0.1:4318".to_owned()),
        ca_pem: ca.map(|pem| pem.as_bytes().to_vec()),
        ..settings(None)
    });
    assert_eq!(built.err(), want);
}
