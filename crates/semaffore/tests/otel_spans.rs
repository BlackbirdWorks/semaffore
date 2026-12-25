//! The server span and the background root span, read from an in-memory exporter behind the tracing port.

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use semaffore_testhelpers::begin_place;
use semaffore_testhelpers::end_place;
use semaffore_testhelpers::probe_store;
use semaffore_testhelpers::refresh_held;
use semaffore_testhelpers::watch_pass;
use std::collections::HashSet;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::routing::{any, post};
use base64::Engine;
use opentelemetry::trace::{SpanKind, Status};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, PeriodicReader, SdkMeterProvider};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SpanData};
use semaffore::streaming::tick_once;
use semaffore_core::changes::{ChangeFeed, Transport};
use semaffore_core::scheduled::Schedule;
use semaffore_core::segments::{Command, MetaRead, Reply, StoreError};
use semaffore_core::source::{BoxFuture, Object, ObjectInfo, SourceError};
use semaffore_core::state::Registry;
use semaffore_core::state::Snapshot;
use semaffore_core::trace::{Component, SharedTracer, SpanEnd};
use semaffore_http::listen::{DEFAULT_DRAIN, Limits, serve_any};
use semaffore_http::traced::Traced;
use semaffore_otel::{OtelTracer, Settings, Variables};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT: &str = "00f067aa0ba902b7";

fn settings(trusted: bool, skip: &[&str]) -> Settings {
    Settings {
        endpoint: None,
        service_name: None,
        sampler: None,
        skip_paths: skip.iter().map(|s| (*s).to_owned()).collect(),
        trusted_caller: trusted,
        version: "test".to_owned(),
        ca_pem: None,
        variables: Variables::default(),
    }
}

fn app(trusted: bool, skip: &[&str]) -> (Traced<Router>, InMemorySpanExporter, Arc<OtelTracer>) {
    let exporter = InMemorySpanExporter::default();
    let tracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings(trusted, skip),
        exporter.clone(),
    ));
    let routes = Router::new()
        .route(
            "/ofrep/v1/evaluate/flags/{flagKey}",
            post(|| async { StatusCode::OK }),
        )
        .route("/echo", post(|body: String| async move { body }))
        .route("/boom", any(|| async { StatusCode::INTERNAL_SERVER_ERROR }))
        .route("/health", any(|| async { StatusCode::OK }))
        .route("/internal/x", any(|| async { StatusCode::OK }))
        .fallback(|| async { StatusCode::NOT_FOUND });
    let shared: SharedTracer = Arc::<OtelTracer>::clone(&tracer);
    (Traced::new(routes, shared), exporter, tracer)
}

async fn call(
    app: &Traced<Router>,
    method: &str,
    uri: &str,
    headers: &[(&str, &str)],
) -> StatusCode {
    let mut request = Request::builder().method(method).uri(uri);
    if !headers
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("host"))
    {
        request = request.header("host", "relay.local");
    }
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let Ok(request) = request.body(Body::empty()) else {
        return StatusCode::BAD_REQUEST;
    };
    app.clone().oneshot(request).await.unwrap().status()
}

fn attr(span: &SpanData, key: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == key)
        .map(|kv| kv.value.to_string())
}

#[tokio::test]
async fn server_span_name_kind_attributes_and_status() {
    struct Row {
        method: &'static str,
        uri: &'static str,
        name: &'static str,
        route: Option<&'static str>,
        status: &'static str,
        error: bool,
    }
    let rows = [
        Row {
            method: "POST",
            uri: "/ofrep/v1/evaluate/flags/abc",
            name: "POST /ofrep/v1/evaluate/flags/{flagKey}",
            route: Some("/ofrep/v1/evaluate/flags/{flagKey}"),
            status: "200",
            error: false,
        },
        Row {
            method: "GET",
            uri: "/boom",
            name: "GET",
            route: None,
            status: "500",
            error: true,
        },
        Row {
            method: "POST",
            uri: "/nothing",
            name: "POST",
            route: None,
            status: "404",
            error: false,
        },
    ];
    for row in rows {
        let (app, exporter, _tracer) = app(false, &[]);
        call(&app, row.method, row.uri, &[("user-agent", "agent/1")]).await;
        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), 1, "{}", row.uri);
        let span = &spans[0];
        assert_eq!(span.name, row.name);
        assert_eq!(span.span_kind, SpanKind::Server);
        assert_eq!(attr(span, "http.route").as_deref(), row.route);
        assert_eq!(attr(span, "semaphore.work").as_deref(), Some("request"));
        assert_eq!(
            attr(span, "http.response.status_code").as_deref(),
            Some(row.status)
        );
        assert_eq!(
            attr(span, "http.request.method").as_deref(),
            Some(row.method)
        );
        assert_eq!(
            attr(span, "user_agent.original").as_deref(),
            Some("agent/1")
        );
        assert_eq!(attr(span, "server.address").as_deref(), Some("relay.local"));
        assert_eq!(
            matches!(span.status, Status::Error { .. }),
            row.error,
            "{}",
            row.uri
        );
    }
}

#[tokio::test]
async fn health_probes_and_skipped_paths_start_no_span() {
    let (app, exporter, _tracer) = app(false, &["/internal/*"]);
    for uri in ["/health", "/internal/x"] {
        call(
            &app,
            "GET",
            uri,
            &[("traceparent", &format!("00-{TRACE}-{PARENT}-01"))],
        )
        .await;
    }
    assert_eq!(exporter.get_finished_spans().unwrap().len(), 0);
}

#[tokio::test]
async fn trusted_caller_decides_what_a_traceparent_does() {
    let header = format!("00-{TRACE}-{PARENT}-01");
    for trusted in [false, true] {
        let (app, exporter, _tracer) = app(trusted, &[]);
        call(
            &app,
            "POST",
            "/ofrep/v1/evaluate/flags/k",
            &[
                ("traceparent", &header),
                ("x-forwarded-for", "9.9.9.9, 203.0.113.7"),
            ],
        )
        .await;
        let spans = exporter.get_finished_spans().unwrap();
        let span = &spans[0];
        let trace = span.span_context.trace_id().to_string();
        if trusted {
            assert_eq!(trace, TRACE);
            assert_eq!(span.parent_span_id.to_string(), PARENT);
            assert_eq!(span.links.links.len(), 0);
            assert_eq!(attr(span, "client.address").as_deref(), Some("203.0.113.7"));
        } else {
            assert_ne!(trace, TRACE);
            assert_eq!(span.parent_span_id, opentelemetry::trace::SpanId::INVALID);
            assert_eq!(span.links.links.len(), 1);
            assert_eq!(
                span.links.links[0].span_context.trace_id().to_string(),
                TRACE
            );
            assert_ne!(attr(span, "client.address").as_deref(), Some("203.0.113.7"));
        }
    }
}

#[tokio::test]
async fn no_key_targeting_key_or_query_is_exported() {
    let decode = |text: &str| {
        String::from_utf8(
            base64::engine::general_purpose::STANDARD
                .decode(text)
                .unwrap(),
        )
        .unwrap()
    };
    let api_key = decode("c2tfdGVzdF9rZXlfdmFsdWU=");
    let targeting = decode("dGFyZ2V0aW5nLXVzZXItNDI=");
    let (app, exporter, _tracer) = app(true, &[]);
    let uri = format!("/ofrep/v1/evaluate/flags/k?apikey={api_key}&targetingKey={targeting}");
    call(
        &app,
        "POST",
        &uri,
        &[
            ("x-api-key", &api_key),
            ("authorization", &format!("Bearer {api_key}")),
            ("baggage", &format!("user={targeting}")),
        ],
    )
    .await;
    let everything = format!("{:?}", exporter.get_finished_spans().unwrap());
    assert!(!everything.contains(&api_key));
    assert!(!everything.contains(&targeting));
}

#[tokio::test]
async fn background_span_is_a_new_root_with_its_component() {
    let (_app, exporter, tracer) = app(true, &[]);
    let tracer: SharedTracer = tracer;
    let mut span = tracer.background(Component::Exporter, "flush");
    span.finish(SpanEnd {
        status: None,
        failed: true,
        ..SpanEnd::default()
    });
    let spans = exporter.get_finished_spans().unwrap();
    let span = &spans[0];
    assert_eq!(span.name, "exporter flush");
    assert_eq!(span.span_kind, SpanKind::Internal);
    assert_eq!(span.parent_span_id, opentelemetry::trace::SpanId::INVALID);
    assert_eq!(attr(span, "semaphore.work").as_deref(), Some("background"));
    assert_eq!(
        attr(span, "semaphore.component").as_deref(),
        Some("exporter")
    );
    assert!(matches!(span.status, Status::Error { .. }));
}

/// The accepted key of the panicking route, in base64.
const PANIC_ROUTE_KEY: &str = "cGFuaWMtcm91dGUta2V5";

#[tokio::test]
async fn a_panicking_route_is_a_500_and_its_span_ends_with_an_error() {
    use semaffore_core::state::Status as Readiness;
    use semaffore_http::server::{AppState, MainService, Settings as HttpSettings};

    let exporter = InMemorySpanExporter::default();
    let tracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings(false, &[]),
        exporter.clone(),
    ));
    // the service checks the key of a keyed route before the inner service: give it one that is accepted
    let api_key = base64::engine::general_purpose::STANDARD
        .decode(PANIC_ROUTE_KEY)
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .unwrap();
    let registry = Arc::new(Registry::new());
    registry.store(Snapshot::new(vec![semaffore_testhelpers::flag_set(
        "set0".to_owned(),
        vec![semaffore_config::ApiKey::from(api_key.clone())],
        Default::default(),
        "v".to_owned(),
        Arc::default(),
    )]));
    let state = AppState {
        registry,
        status: Arc::new(Readiness::new()),
        clock: Arc::new(semaffore_testhelpers::FixedClock(
            jiff::Timestamp::UNIX_EPOCH,
        )),
        settings: Arc::new(HttpSettings::default()),
    };
    let routes = Router::new().route(
        "/ofrep/v1/evaluate/flags/{flagKey}",
        post(|| async {
            if true {
                std::panic::resume_unwind(Box::new("panic text"));
            }
            StatusCode::OK
        }),
    );
    // the order of the wiring: the span outside the headers and the panic catch, so it sees the 500
    // kept alive: dropping the tracer shuts the exporter down and clears it
    let shared: SharedTracer = Arc::<OtelTracer>::clone(&tracer);
    let app = Traced::new(MainService::keyed(routes, &state), shared);
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/ofrep/v1/evaluate/flags/abc")
                .header("host", "relay.local")
                .header("x-api-key", api_key)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert!(response.headers().contains_key("x-content-type-options"));
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    let span = &spans[0];
    assert_eq!(span.name, "POST /ofrep/v1/evaluate/flags/{flagKey}");
    assert_eq!(
        attr(span, "http.response.status_code").as_deref(),
        Some("500")
    );
    assert!(matches!(span.status, Status::Error { .. }));
}

#[tokio::test]
async fn an_untrusted_caller_cannot_steer_sampling() {
    use semaffore_config::Sampler;
    struct Row {
        sampler: Sampler,
        flags: &'static str,
        want_spans: usize,
    }
    let rows = [
        // the remote "sampled" flag does not force a span when the sampler says off
        Row {
            sampler: Sampler::ParentbasedAlwaysOff,
            flags: "01",
            want_spans: 0,
        },
        // the remote "not sampled" flag does not drop a span when the sampler says on
        Row {
            sampler: Sampler::ParentbasedAlwaysOn,
            flags: "00",
            want_spans: 1,
        },
    ];
    for row in rows {
        let exporter = InMemorySpanExporter::default();
        let mut set = settings(false, &[]);
        set.sampler = Some(row.sampler);
        let tracer = Arc::new(OtelTracer::with_simple_exporter(&set, exporter.clone()));
        let shared: SharedTracer = tracer;
        let routes = Router::new().route(
            "/ofrep/v1/evaluate/flags/{flagKey}",
            post(|| async { StatusCode::OK }),
        );
        let app = Traced::new(routes, shared);
        let header = format!("00-{TRACE}-{PARENT}-{}", row.flags);
        call(
            &app,
            "POST",
            "/ofrep/v1/evaluate/flags/k",
            &[("traceparent", &header)],
        )
        .await;
        assert_eq!(
            exporter.get_finished_spans().unwrap().len(),
            row.want_spans,
            "{}",
            row.flags
        );
    }
}

#[tokio::test]
async fn malformed_trace_headers_are_no_parent_and_no_link() {
    let long = "a".repeat(5000);
    let rows: [(&str, &str); 5] = [
        ("garbage", ""),
        (
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
            "",
        ),
        (
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "",
        ),
        (
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
            "a=b",
        ),
        ("", long.as_str()),
    ];
    for trusted in [false, true] {
        for (traceparent, tracestate) in rows {
            let (app, exporter, _tracer) = app(trusted, &[]);
            let mut headers = vec![("tracestate", tracestate)];
            if !traceparent.is_empty() {
                headers.push(("traceparent", traceparent));
            }
            let status = call(&app, "POST", "/ofrep/v1/evaluate/flags/k", &headers).await;
            assert_eq!(status, StatusCode::OK);
            let spans = exporter.get_finished_spans().unwrap();
            assert_eq!(spans.len(), 1, "{traceparent}");
            assert_eq!(spans[0].links.links.len(), 0, "{traceparent}");
            assert_eq!(
                spans[0].parent_span_id,
                opentelemetry::trace::SpanId::INVALID,
                "{traceparent}"
            );
        }
    }
}

#[tokio::test]
async fn query_is_never_exported_as_the_go_relay_does() {
    // the Go relay replaces the URL of the traced request by one without query before huma-middleware reads it, so the
    // server span has no `url.query`, whatever the keys are
    let (app, exporter, _tracer) = app(false, &[]);
    call(
        &app,
        "POST",
        "/ofrep/v1/evaluate/flags/abc?X-Amz-Signature=c2VjcmV0&plain=1",
        &[],
    )
    .await;
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(attr(&spans[0], "url.query"), None);
    assert_eq!(
        attr(&spans[0], "url.path").as_deref(),
        Some("/ofrep/v1/evaluate/flags/abc")
    );
    for kv in &spans[0].attributes {
        assert!(!kv.value.to_string().contains("plain"));
    }
}

#[tokio::test]
async fn body_sizes_protocol_version_and_bounded_fields_as_the_go_relay_records() {
    let (app, exporter, _tracer) = app(false, &[]);
    let request = Request::builder()
        .method("POST")
        .uri("/echo")
        .version(http::Version::HTTP_2)
        .header("host", "relay.local")
        .body(Body::from("twelve bytes"))
        .unwrap();
    app.clone().oneshot(request).await.unwrap();
    // no body at all: neither size is recorded
    call(&app, "GET", "/boom", &[]).await;
    let long = format!("/{}", "a".repeat(5000));
    call(&app, "GET", &long, &[]).await;
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 3);
    let echo = &spans[0];
    assert_eq!(attr(echo, "http.request.body.size").as_deref(), Some("12"));
    assert_eq!(attr(echo, "http.response.body.size").as_deref(), Some("12"));
    assert_eq!(
        attr(echo, "network.protocol.version").as_deref(),
        Some("2.0")
    );
    let empty = &spans[1];
    assert_eq!(attr(empty, "http.request.body.size"), None);
    assert_eq!(attr(empty, "http.response.body.size"), None);
    assert_eq!(
        attr(empty, "network.protocol.version").as_deref(),
        Some("1.1")
    );
    let path = attr(&spans[2], "url.path").unwrap();
    assert!(path.ends_with("...[cut: 5001 bytes]"), "{}", path.len());
    assert_eq!(path.len(), 2048 + "...[cut: 5001 bytes]".len());
}

// no key is needed for either, and the span queue is bounded by count only
#[tokio::test]
async fn a_long_user_agent_and_a_long_method_are_cut_on_the_span() {
    let (app, exporter, _tracer) = app(false, &[]);
    let long = "A".repeat(5000);
    call(&app, &long, "/boom", &[("user-agent", &long)]).await;
    let spans = exporter.get_finished_spans().unwrap();
    let want = format!("{}...[cut: 5000 bytes]", "A".repeat(2048));
    for name in ["user_agent.original", "http.request.method_original"] {
        assert_eq!(
            attr(&spans[0], name).as_deref(),
            Some(want.as_str()),
            "{name}"
        );
    }
}

#[tokio::test]
async fn health_and_skip_decisions_use_the_cleaned_path() {
    let (app, exporter, _tracer) = app(false, &["/internal/*"]);
    for uri in [
        "//health",
        "/%68ealth",
        "/a/../health",
        "/internal/./x",
        "//internal//x",
    ] {
        call(&app, "GET", uri, &[]).await;
    }
    assert_eq!(exporter.get_finished_spans().unwrap().len(), 0);
    // a trailing slash is another path: traced
    call(&app, "GET", "/health/", &[]).await;
    assert_eq!(exporter.get_finished_spans().unwrap().len(), 1);
}

// Go `url.PathUnescape`: an escape is `%` and two hex digits; `%+5` is none, so the text stays
#[tokio::test]
async fn an_escape_of_the_path_is_two_hex_digits() {
    for (name, uri, skipped) in [
        ("two hex digits", "/%69nternal/x", "/internal/x"),
        ("a sign is no hex digit", "/%+5x", "/%+5x"),
        ("a cut escape", "/x%2", "/x%2"),
    ] {
        let (app, exporter, _tracer) = app(false, &[skipped]);
        call(&app, "GET", uri, &[]).await;
        assert_eq!(exporter.get_finished_spans().unwrap().len(), 0, "{name}");
    }
}

#[tokio::test]
async fn forwarded_client_entries_and_the_user_agent_as_the_go_relay_exports_them() {
    let long = "1".repeat(300);
    // base64 of a secret-shaped agent text: Go records the agent as the client sent it, and so does this relay
    let agent = String::from_utf8(
        base64::engine::general_purpose::STANDARD
            .decode("c2stYWdlbnQtdGV4dA==")
            .unwrap(),
    )
    .unwrap();
    for (entry, want) in [
        ("2001:db8::1", Some("2001:db8::1")),
        ("[2001:db8::1]", Some("2001:db8::1")),
        ("[2001:db8::1]:443", Some("2001:db8::1")),
        ("203.0.113.7:8080", Some("203.0.113.7")),
        ("not-an-address", None),
        (long.as_str(), None),
    ] {
        let (app, exporter, _tracer) = app(true, &[]);
        call(
            &app,
            "GET",
            "/boom",
            &[("x-forwarded-for", entry), ("user-agent", &agent)],
        )
        .await;
        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(
            attr(&spans[0], "client.address").as_deref(),
            want,
            "{entry}"
        );
        assert_eq!(
            attr(&spans[0], "user_agent.original").as_deref(),
            Some(agent.as_str())
        );
    }
}

#[tokio::test]
async fn the_host_header_is_split_without_brackets() {
    let rows = [
        ("[::1]:8080", "::1", Some("8080")),
        ("[::1]", "::1", None),
        ("relay.local:8080", "relay.local", Some("8080")),
        ("relay.local", "relay.local", None),
    ];
    for (host, want_address, want_port) in rows {
        let (app, exporter, _tracer) = app(false, &[]);
        call(&app, "POST", "/echo", &[("host", host)]).await;
        let spans = exporter.get_finished_spans().unwrap();
        assert_eq!(spans.len(), 1, "{host}");
        assert_eq!(
            attr(&spans[0], "server.address").as_deref(),
            Some(want_address),
            "{host}"
        );
        assert_eq!(
            attr(&spans[0], "server.port").as_deref(),
            want_port,
            "{host}"
        );
    }
}

struct HangingSegmentStore;

impl semaffore_core::segments::Store for HangingSegmentStore {
    fn round_trip<'a>(
        &'a self,
        _: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(std::future::pending())
    }

    fn members<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(std::future::pending())
    }

    fn metadata<'a>(&'a self, _: &'a [String]) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(std::future::pending())
    }

    fn version<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(std::future::pending())
    }
}

fn seg_attrs(span: &SpanData) -> std::collections::BTreeMap<String, String> {
    span.attributes
        .iter()
        .map(|kv| (kv.key.as_str().to_owned(), kv.value.to_string()))
        .collect()
}

fn assert_segment_span(span: &SpanData, want_name: &str, want_error: bool) {
    let want_attrs: std::collections::BTreeMap<String, String> = [
        ("semaphore.work", "background"),
        ("semaphore.component", "segments"),
        ("semaphore.segment.connection", "audiences"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect();
    assert_eq!(span.name, want_name);
    assert_eq!(span.span_kind, SpanKind::Internal);
    assert_eq!(span.parent_span_id, opentelemetry::trace::SpanId::INVALID);
    assert_eq!(span.instrumentation_scope.name(), "semaphore");
    assert_eq!(seg_attrs(span), want_attrs, "{want_name}");
    if want_error {
        assert_eq!(
            span.status,
            Status::error("segment store refresh failed"),
            "{want_name}"
        );
    } else {
        assert_eq!(span.status, Status::Unset, "{want_name}");
    }
    let rendered = format!("{span:?}");
    assert!(!rendered.contains("secret-seg"), "{want_name}");
    assert!(!rendered.contains("alice-member-id"), "{want_name}");
}

async fn run_one_meta_pass(registry: Arc<Registry>, tracer: SharedTracer) {
    use semaffore_core::poll::{MetaWatch, run_meta_watch};
    use semaffore_testhelpers::{ManualWaiter, Passes};
    use std::time::Duration;

    let waiter = Arc::new(ManualWaiter::new());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let task = {
        let waiter = Arc::clone(&waiter);
        let hook = passes.hook();
        tokio::spawn(async move {
            run_meta_watch(
                MetaWatch {
                    connection: "audiences".to_owned(),
                    registry,
                    on_pass: hook,
                    tracer: Some(tracer),
                },
                waiter.as_ref(),
                |_| Duration::ZERO,
                stopped,
            )
            .await;
        })
    };
    while waiter.waits() < 1 {
        tokio::task::yield_now().await;
    }
    waiter.tick();
    while waiter.waits() < 2 {
        tokio::task::yield_now().await;
    }
    passes.idle().await;
    let _ = stop.send(true);
    assert!(matches!(task.await, Ok(())));
}

/// Port of Go `TestRunVersions_BackgroundSpans`: snapshot refresh, lookup version check, and held-set refresh each emit
/// a root span with exact attributes, no segment name or member ID, and error status only on store failure.
#[tokio::test]
async fn segment_background_spans_are_roots_with_connection_attribute() {
    use semaffore_core::segments::{ConnStates, Due, SegmentSetup, Store};
    use semaffore_core::state::{SegmentsHandle, Snapshot};
    use semaffore_eval::Queries;
    use semaffore_testhelpers::{ManualTicker, MemoryStore};
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicU64;
    use std::time::Duration;

    let exporter = InMemorySpanExporter::default();
    let tracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings(false, &[]),
        exporter.clone(),
    ));
    let shared_tracer: SharedTracer = Arc::<OtelTracer>::clone(&tracer);

    let store = Arc::new(MemoryStore::new());
    store.put_version("ver-snap", "1");
    store.put_version("ver-look", "1");
    store.put_set("semaphore:segment:{secret-seg}", &["alice-member-id"]);
    let clock = Arc::new(ManualTicker::default());
    let shared_store: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::segments::CallBound::default(),
        stores: BTreeMap::from([("audiences".to_owned(), shared_store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let doc = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file("segments:\n\
         - {name: secret-seg, connection: audiences, mode: snapshot, version: {key: ver-snap, interval: 1s}}\n\
         - {name: secret-look, connection: audiences, mode: lookup, lru: {hold: true, maxEntries: 100, ttl: 10s, negativeTtl: 10s}, version: {key: ver-look, interval: 1s}}\n"))
    .unwrap();
    let segments = Arc::new(setup.build(&doc.segments));
    let set_state = semaffore_testhelpers::flag_set(
        "set0".to_owned(),
        Vec::new(),
        (BTreeMap::new(), Queries::default()),
        "v".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
    .with_segments(BTreeMap::new(), Some(SegmentsHandle(Arc::clone(&segments))));
    let registry = Arc::new(Registry::new());
    registry.store(Snapshot::new(vec![set_state]));

    run_one_meta_pass(registry, Arc::clone(&shared_tracer)).await;
    assert_eq!(refresh_held(&segments, Some(&shared_tracer)).await, 0);

    store.set_down(true);
    assert!(watch_pass(&segments, "audiences", Due::ALL, Some(&shared_tracer)).await > 0);
    clock.advance(Duration::from_secs(20));
    assert!(refresh_held(&segments, Some(&shared_tracer)).await > 0);

    let spans = exporter.get_finished_spans().unwrap();
    let find = |name: &str| -> Vec<&SpanData> { spans.iter().filter(|s| s.name == name).collect() };
    let snaps = find("segments snapshot refresh");
    let vers = find("segments version check");
    let holds = find("segments hold refresh");
    assert_eq!(snaps.len(), 2);
    assert_eq!(vers.len(), 2);
    assert_eq!(holds.len(), 2);
    assert_segment_span(snaps[0], "segments snapshot refresh", false);
    assert_segment_span(snaps[1], "segments snapshot refresh", true);
    assert_segment_span(vers[0], "segments version check", false);
    assert_segment_span(vers[1], "segments version check", true);
    assert_segment_span(holds[0], "segments hold refresh", false);
    assert_segment_span(holds[1], "segments hold refresh", true);
}

/// Port of Go `TestRunVersions_BackgroundSpans_CutIsNoError`: dropping an in-flight segment refresh ends without error.
#[tokio::test]
async fn segment_background_span_cut_by_shutdown_is_no_error() {
    use semaffore_core::segments::{ConnStates, Due, SegmentSetup, Store};
    use semaffore_testhelpers::ManualTicker;
    use std::collections::BTreeMap;

    let exporter = InMemorySpanExporter::default();
    let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings(false, &[]),
        exporter.clone(),
    ));
    let hung: Arc<dyn Store> = Arc::new(HangingSegmentStore);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::segments::CallBound::default(),
        stores: BTreeMap::from([("audiences".to_owned(), hung)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let doc = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file("segments:\n  - {name: secret-seg, connection: audiences, mode: snapshot, version: {key: ver, interval: 1s}}\n"))
    .unwrap();
    let segments = setup.build(&doc.segments);
    {
        let mut fut = std::pin::pin!(watch_pass(&segments, "audiences", Due::ALL, Some(&tracer)));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(matches!(
            fut.as_mut().poll(&mut cx),
            std::task::Poll::Pending
        ));
    }
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    assert_segment_span(&spans[0], "segments snapshot refresh", false);
}

/// A lookup segment whose convention metadata read is denied emits one span for the pass that discovered the denial,
/// and no phantom `segments version check` span while backed off.
#[tokio::test]
async fn denied_lookup_metadata_emits_no_phantom_version_span_while_backed_off() {
    use semaffore_core::segments::{ConnStates, Due, MetaRead, SegmentSetup, Store, meta_key};
    use semaffore_testhelpers::{ManualTicker, MemoryStore};
    use std::collections::BTreeMap;

    let exporter = InMemorySpanExporter::default();
    let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings(false, &[]),
        exporter.clone(),
    ));
    let store = Arc::new(MemoryStore::new());
    store.put_meta(&meta_key("", "secret-look"), MetaRead::Denied);
    let shared_store: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::segments::CallBound::default(),
        stores: BTreeMap::from([("audiences".to_owned(), shared_store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let doc = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file("segments:\n  - {name: secret-look, connection: audiences, mode: lookup, lru: {hold: false}}\n"))
    .unwrap();
    let segments = setup.build(&doc.segments);
    assert_eq!(
        watch_pass(&segments, "audiences", Due::ALL, Some(&tracer)).await,
        0
    );
    assert_eq!(
        watch_pass(&segments, "audiences", Due::ALL, Some(&tracer)).await,
        0
    );
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    assert_segment_span(&spans[0], "segments version check", false);
}

/// A segment store whose lookups never answer.
struct SilentStore;

#[cfg(test)]
impl semaffore_core::segments::Store for SilentStore {
    fn round_trip<'a>(
        &'a self,
        _commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(std::future::pending())
    }

    fn members<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(std::future::pending())
    }

    fn size<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(std::future::pending())
    }

    fn metadata<'a>(
        &'a self,
        _keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(std::future::pending())
    }

    fn version<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(std::future::pending())
    }
}

/// A timer whose every wait is over at once.
struct Elapsed;

#[cfg(test)]
impl semaffore_core::poll::Waiter for Elapsed {
    fn wait(&self, _delay: std::time::Duration) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

#[tokio::test]
async fn the_lookup_span_of_a_call_over_its_bound_says_timeout_as_in_semaphore() {
    use semaffore_core::segments::{CallBound, ConnStates, SegmentSetup, Store};
    use semaffore_testhelpers::ManualTicker;

    let (_app, exporter, tracer) = app(false, &[]);
    let tracer: SharedTracer = tracer;
    let store: Arc<dyn Store> = Arc::new(SilentStore);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::new(None, Arc::new(Elapsed)),
        stores: std::collections::BTreeMap::from([("audiences".to_owned(), store)]),
        prefixes: std::collections::BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let document = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(
        "segments:\n  - {name: s, connection: audiences, mode: lookup, lru: {hold: false}}\n",
    ))
    .unwrap();
    let segments = setup.build(&document.segments);
    let mut request = tracer.background(Component::Segments, "test");
    let _ = segments
        .prefetch_traced(&[("s", "u")], &request.trace())
        .await;
    request.finish(SpanEnd::default());
    let spans = exporter.get_finished_spans().unwrap();
    let span = spans.iter().find(|s| s.name == "segmentLookups").unwrap();
    assert_eq!(
        attr(span, "semaphore.segment.result").as_deref(),
        Some("timeout")
    );
    assert_eq!(span.status, Status::error("timeout"));
}

/// A loader of one flag set of one flag, from files in `dir`.
#[expect(
    clippy::unwrap_used,
    reason = "a fixture of tests: a failure ends the test"
)]
async fn one_set_parts(dir: &std::path::Path) -> semaffore::wire::Parts {
    std::fs::create_dir_all(dir.join("sets")).unwrap();
    std::fs::write(
        dir.join("sets/a.yaml"),
        "name: a\npublic: true\nflags:\n  - key: f.yaml\n",
    )
    .unwrap();
    std::fs::write(
        dir.join("f.yaml"),
        "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
    )
    .unwrap();
    let port = semaffore_testhelpers::free_port();
    let yaml = format!(
        "version: 2\nconnections:\n  one: {{type: file, path: {}}}\nflagSets:\n  sources:\n    - {{connection: one, prefix: sets/}}\nserver:\n  listeners:\n    - {{name: api, address: \"127.0.0.1:{port}\"}}\n",
        dir.display(),
    );
    from_bootstrap::from_bootstrap(&semaffore_testhelpers::bootstrap(&yaml).unwrap(), &|_| None)
        .await
        .unwrap()
}

async fn one_set_loader(dir: &std::path::Path) -> semaffore_core::loader::Loader {
    let parts = one_set_parts(dir).await;
    semaffore_core::loader::Loader::new(
        parts.loader,
        parts.sources,
        Arc::new(Registry::new()),
        Arc::new(semaffore_core::state::Status::new()),
    )
}

/// Semaphore `lane.endPass`: the span of a pass says how many keys the listings held and how many flag sets changed.
#[tokio::test]
async fn the_poll_span_counts_what_was_listed_and_what_changed() {
    let dir = tempfile::tempdir().unwrap();
    let exporter = InMemorySpanExporter::default();
    let mut loader =
        semaffore_testhelpers::Steps::new(one_set_loader(dir.path()).await.with_tracer(Arc::new(
            OtelTracer::with_simple_exporter(&settings(false, &[]), exporter.clone()),
        )));
    loader.pass().await;
    loader.pass().await;
    let got: Vec<(String, String)> = exporter
        .get_finished_spans()
        .unwrap()
        .iter()
        .filter(|span| span.name == "flagsource poll")
        .map(|span| {
            let attrs = seg_attrs(span);
            (
                attrs["semaphore.flagsource.listed"].clone(),
                attrs["semaphore.flagsource.changed"].clone(),
            )
        })
        .collect();
    let want = [("1", "1"), ("1", "0")].map(|(l, c)| (l.to_owned(), c.to_owned()));
    assert_eq!(got, want);
}

/// A source whose listing never answers; it says when it was asked.
struct Hanging(Arc<tokio::sync::Notify>);

impl semaffore_core::source::Source for Hanging {
    fn list<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        self.0.notify_one();
        Box::pin(std::future::pending())
    }

    fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(std::future::pending())
    }
}

/// Semaphore `lane.endPass`: a pass that the stop of the relay cuts is `cancelled`, which is not an error.
#[tokio::test]
async fn a_pass_that_is_cut_has_the_cancelled_result() {
    let dir = tempfile::tempdir().unwrap();
    let asked = Arc::new(tokio::sync::Notify::new());
    let exporter = InMemorySpanExporter::default();
    let mut parts = one_set_parts(dir.path()).await;
    parts
        .sources
        .insert("one".to_owned(), Arc::new(Hanging(Arc::clone(&asked))));
    let mut loader = semaffore_testhelpers::Steps::new(
        semaffore_core::loader::Loader::new(
            parts.loader,
            parts.sources,
            Arc::new(Registry::new()),
            Arc::new(semaffore_core::state::Status::new()),
        )
        .with_tracer(Arc::new(OtelTracer::with_simple_exporter(
            &settings(false, &[]),
            exporter.clone(),
        ))),
    );
    tokio::select! {
        biased;
        _ = loader.pass() => unreachable!("the listing never answers"),
        () = asked.notified() => {}
    }
    let spans = exporter.get_finished_spans().unwrap();
    let poll = spans
        .iter()
        .find(|span| span.name == "flagsource poll")
        .unwrap();
    assert_eq!(poll.status, Status::Unset);
    assert_eq!(seg_attrs(poll)["semaphore.flagsource.result"], "cancelled");
}

/// Semaphore `lane.endPass` of a pass abandoned at its bound (`lane.readPass`): the result is `failed`, an error.
#[tokio::test]
async fn a_pass_abandoned_at_its_bound_is_a_failed_pass() {
    use semaffore_core::poll::{PollSettings, Waiter};
    use semaffore_testhelpers::{ManualWaiter, wait_until};
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let asked = Arc::new(tokio::sync::Notify::new());
    let exporter = InMemorySpanExporter::default();
    let mut parts = one_set_parts(dir.path()).await;
    parts
        .sources
        .insert("one".to_owned(), Arc::new(Hanging(Arc::clone(&asked))));
    let loader = semaffore_core::loader::Loader::new(
        parts.loader,
        parts.sources,
        Arc::new(Registry::new()),
        Arc::new(semaffore_core::state::Status::new()),
    )
    .with_tracer(Arc::new(OtelTracer::with_simple_exporter(
        &settings(false, &[]),
        exporter.clone(),
    )));
    let (schedule, bound) = (Arc::new(ManualWaiter::new()), Arc::new(ManualWaiter::new()));
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (schedule, Arc::<ManualWaiter>::clone(&bound));
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let lanes = tokio::spawn(semaffore_core::supervisor::run_lanes(
        loader,
        semaffore_core::supervisor::Schedule {
            settings: PollSettings::default(),
            waits,
            spread: semaffore_core::poll::Spread::new(1),
        },
        stopped,
        None,
        None,
    ));
    asked.notified().await;
    bound.tick();
    let ended = || {
        exporter
            .get_finished_spans()
            .unwrap()
            .into_iter()
            .find(|span| span.name == "flagsource poll")
    };
    let finished = async || ended().is_some();
    assert!(wait_until(Duration::from_millis(1), Duration::from_secs(30), finished).await);
    let poll = ended().unwrap();
    assert_eq!(poll.status, Status::error("failed"));
    assert_eq!(seg_attrs(&poll)["semaphore.flagsource.result"], "failed");
    stop.send(true).unwrap();
    bound.tick();
    lanes.await.unwrap();
}

/// A request that goes away (its client closed the connection) is not the bound of the check: semaphore runs the check
/// apart from its requests, so their leaving is no failure of it.
#[tokio::test]
async fn a_check_whose_request_goes_away_is_not_a_failed_span() {
    use semaffore_core::poll::Waiter;
    use semaffore_core::ratelimit::{Elapsed, Monotonic};
    use semaffore_core::refresh::{BoundedCheck, ConfigCheck, Places};
    use semaffore_testhelpers::{ManualWaiter, wait_until};
    use std::time::Duration;

    let exporter = InMemorySpanExporter::default();
    let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings(false, &[]),
        exporter.clone(),
    ));
    let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
    let waiter: Arc<dyn Waiter> = Arc::new(ManualWaiter::new());
    let places = Arc::new(Places::new(1, Duration::ZERO, &clock, &waiter));
    let check = Arc::new(
        BoundedCheck::new(
            Arc::clone(&places),
            Duration::from_secs(2),
            (Arc::<dyn Waiter>::clone(&waiter), waiter),
            clock,
            Duration::from_secs(3600),
        )
        .with_tracer(Some(tracer)),
    );
    let request = tokio::spawn({
        let check = Arc::clone(&check);
        async move { check.check_now("a", &["a".to_owned()]).await }
    });
    // the pass is asked after the span of the check started
    let asked = async || semaffore_testhelpers::asked_places(&places).contains(&0);
    assert!(wait_until(Duration::from_millis(1), Duration::from_secs(30), asked).await);
    request.abort();
    assert!(request.await.unwrap_err().is_cancelled());

    let checks = || -> Vec<_> {
        exporter
            .get_finished_spans()
            .unwrap()
            .into_iter()
            .filter(|span| span.name == "configsync check")
            .map(|span| span.status)
            .collect()
    };
    assert_eq!(checks(), [], "the check goes on");
    begin_place(&places, 0);
    end_place(&places, 0, &[0]);
    let ended = async || !checks().is_empty();
    assert!(wait_until(Duration::from_millis(1), Duration::from_secs(30), ended).await);
    assert_eq!(checks(), [Status::Unset]);
}

/// Semaphore `segBinding.probe`: the check of the store is background work of its own, until it passes.
#[tokio::test]
async fn the_store_check_has_a_root_span_until_it_passes() {
    use semaffore_core::segments::{ConnStates, InitError, SegmentSetup, Store};
    use semaffore_testhelpers::{ManualTicker, MemoryStore};
    use std::collections::BTreeMap;

    let exporter = InMemorySpanExporter::default();
    let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings(false, &[]),
        exporter.clone(),
    ));
    let store = Arc::new(MemoryStore::new());
    // not connected, then refused, then passed
    store.script_init([
        None,
        Some(Err(InitError::Transaction("refused"))),
        Some(Ok(())),
    ]);
    let shared: Arc<dyn Store> = store;
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::segments::CallBound::default(),
        stores: BTreeMap::from([("audiences".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let doc = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(
        "segments:\n  - {name: secret-seg, connection: audiences, mode: lookup}\n",
    ))
    .unwrap();
    let segments = setup.build(&doc.segments);
    for _ in 0..4 {
        probe_store(&segments, "audiences", Some(&tracer)).await;
    }
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 3, "a check that passed is not run again");
    // semaphore `lazyBinding.Init`: a store that is not connected is a failed check
    assert_segment_span(&spans[0], "segments store check", true);
    assert_segment_span(&spans[1], "segments store check", true);
    assert_segment_span(&spans[2], "segments store check", false);
}

/// Semaphore `Gate.check`: one span for each round, failed when the check reaches its own bound, whether or not a
/// request still waits for it.
#[tokio::test]
async fn a_check_that_is_cut_is_one_failed_span() {
    use semaffore_core::poll::Waiter;
    use semaffore_core::ratelimit::{Elapsed, Monotonic};
    use semaffore_core::refresh::{BoundedCheck, ConfigCheck, Places};
    use semaffore_testhelpers::{ManualWaiter, wait_until};
    use std::time::Duration;

    let exporter = InMemorySpanExporter::default();
    let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings(false, &[]),
        exporter.clone(),
    ));
    let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
    let places_wait: Arc<dyn Waiter> = Arc::new(ManualWaiter::new());
    // no lane runs the place, so a check never ends by itself
    let places = Arc::new(Places::new(1, Duration::ZERO, &clock, &places_wait));
    let bound = Arc::new(ManualWaiter::new());
    let slot: Arc<dyn Waiter> = Arc::new(ManualWaiter::new());
    let check = BoundedCheck::new(
        places,
        Duration::from_secs(2),
        (Arc::<ManualWaiter>::clone(&bound), slot),
        clock,
        Duration::from_secs(3600),
    )
    .with_tracer(Some(tracer));
    let names = ["a".to_owned()];
    let until = async |ready: &dyn Fn() -> bool| {
        let ready = async || ready();
        assert!(wait_until(Duration::from_millis(1), Duration::from_secs(30), ready).await);
    };
    let checks = || -> Vec<_> {
        exporter
            .get_finished_spans()
            .unwrap()
            .into_iter()
            .filter(|span| span.name == "configsync check")
            .map(|span| span.status)
            .collect()
    };

    let (ok, ()) = tokio::join!(check.check_now("a", &names), async {
        // the bound of the request and the one of the check
        until(&|| bound.waits() >= 2).await;
        bound.tick();
        bound.tick();
    });
    assert!(!ok);
    until(&|| !checks().is_empty()).await;
    assert_eq!(checks(), [Status::error("check failed")]);
}

/// Semaphore `configsync.Gate.check` and `lane.wakeFor`: the check that a request asks for is a root span linked to the
/// request, and the pass it asks for is a root span linked to the check.
#[tokio::test]
async fn a_check_links_its_request_and_the_pass_links_the_check() {
    use semaffore_core::poll::Waiter;
    use semaffore_core::poll::{PollSettings, Polling, Spread, run_refreshable};
    use semaffore_core::ratelimit::{Elapsed, Monotonic};
    use semaffore_core::refresh::{BoundedCheck, ConfigCheck, Places};
    use semaffore_core::trace::SpanLink;
    use semaffore_testhelpers::{ManualWaiter, wait_until};
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let exporter = InMemorySpanExporter::default();
    let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings(false, &[]),
        exporter.clone(),
    ));
    let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
    let waiter = Arc::new(ManualWaiter::new());
    let loader = one_set_loader(dir.path())
        .await
        .with_tracer(Arc::clone(&tracer));
    let places_wait: Arc<dyn Waiter> = Arc::new(ManualWaiter::new());
    let places = Arc::new(Places::new(
        loader.places(),
        Duration::ZERO,
        &clock,
        &places_wait,
    ));
    let loader = loader.with_place_map(places.map());
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(run_refreshable(
        Polling {
            loader,
            settings: PollSettings::default(),
            waiter: Arc::<ManualWaiter>::clone(&waiter),
            spread: Spread::new(1),
            stop: stopped,
        },
        Some(Arc::clone(&places)),
    ));
    let spans = |name: &str| -> Vec<SpanData> {
        let all = exporter.get_finished_spans().unwrap();
        all.into_iter().filter(|span| span.name == name).collect()
    };
    let every = Duration::from_millis(10);
    let bound = Duration::from_secs(30);
    // the first pass ran and its lane waits for the next one
    let first = async || waiter.waits() >= 1 && !spans("flagsource poll").is_empty();
    assert!(wait_until(every, bound, first).await);
    let check = BoundedCheck::new(
        Arc::clone(&places),
        bound,
        (Arc::new(ManualWaiter::new()), Arc::new(ManualWaiter::new())),
        clock,
        Duration::ZERO,
    )
    .with_tracer(Some(tracer));
    let request = SpanLink::new([1; 16], [2; 8], 1).unwrap();
    let before = spans("flagsource poll").len();
    assert!(check.check_for("a", &["a".to_owned()], Some(request)).await);
    let asked = async || spans("flagsource poll").len() > before;
    assert!(wait_until(every, bound, asked).await);
    let _ = stop.send(true);
    assert!(matches!(task.await, Ok(())));

    let checks = spans("configsync check");
    assert_eq!(checks.len(), 1);
    assert_eq!(
        checks[0].parent_span_id,
        opentelemetry::trace::SpanId::INVALID
    );
    assert_eq!(checks[0].status, Status::Unset);
    let linked: Vec<[u8; 8]> = checks[0]
        .links
        .iter()
        .map(|link| link.span_context.span_id().to_bytes())
        .collect();
    assert_eq!(linked, [[2; 8]]);
    let polls = spans("flagsource poll");
    let linked: Vec<_> = polls
        .last()
        .unwrap()
        .links
        .iter()
        .map(|link| link.span_context.span_id())
        .collect();
    assert_eq!(linked, [checks[0].span_context.span_id()]);
}

/// Semaphore `source.askPlace`: the check is kept with the ask, so a scheduled pass that begins while the check waits
/// for the end of the place's interval links nothing, and the pass the check asks for links it.
#[tokio::test]
async fn a_scheduled_pass_does_not_take_the_link_of_a_check_that_waits_for_its_turn() {
    use semaffore_core::poll::Waiter;
    use semaffore_core::poll::{PollSettings, Polling, Spread, run_refreshable};
    use semaffore_core::ratelimit::{Elapsed, Monotonic};
    use semaffore_core::refresh::{BoundedCheck, ConfigCheck, Places};
    use semaffore_core::trace::SpanLink;
    use semaffore_testhelpers::{ManualWaiter, wait_until};
    use std::time::Duration;

    let dir = tempfile::tempdir().unwrap();
    let exporter = InMemorySpanExporter::default();
    let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings(false, &[]),
        exporter.clone(),
    ));
    let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
    let waiter = Arc::new(ManualWaiter::new());
    let turns = Arc::new(ManualWaiter::new());
    let places_wait: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&turns);
    let loader = one_set_loader(dir.path())
        .await
        .with_tracer(Arc::clone(&tracer));
    let places = Arc::new(Places::new(
        loader.places(),
        Duration::from_secs(3600),
        &clock,
        &places_wait,
    ));
    let loader = loader.with_place_map(places.map());
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(run_refreshable(
        Polling {
            loader,
            settings: PollSettings::default(),
            waiter: Arc::<ManualWaiter>::clone(&waiter),
            spread: Spread::new(1),
            stop: stopped,
        },
        Some(Arc::clone(&places)),
    ));
    let spans = |name: &str| -> Vec<SpanData> {
        let all = exporter.get_finished_spans().unwrap();
        all.into_iter().filter(|span| span.name == name).collect()
    };
    let every = Duration::from_millis(10);
    let bound = Duration::from_secs(30);
    let polled = async |count: usize| {
        wait_until(every, bound, async || {
            spans("flagsource poll").len() >= count
        })
        .await
    };
    assert!(polled(1).await);
    let check = Arc::new(
        BoundedCheck::new(
            Arc::clone(&places),
            bound,
            (Arc::new(ManualWaiter::new()), Arc::new(ManualWaiter::new())),
            clock,
            Duration::ZERO,
        )
        .with_tracer(Some(tracer)),
    );
    let request = SpanLink::new([1; 16], [2; 8], 1).unwrap();
    // the first check finds the place free and starts its interval
    assert!(check.check_for("a", &["a".to_owned()], Some(request)).await);
    assert!(polled(2).await);
    let second = tokio::spawn({
        let check = Arc::clone(&check);
        async move { check.check_for("a", &["a".to_owned()], Some(request)).await }
    });
    assert!(wait_until(every, bound, async || turns.waits() >= 1).await);
    waiter.tick();
    assert!(polled(3).await);
    turns.tick();
    assert!(matches!(second.await, Ok(true)));
    assert!(polled(4).await);
    let _ = stop.send(true);
    assert!(matches!(task.await, Ok(())));

    let checks = spans("configsync check");
    let got: Vec<Vec<_>> = spans("flagsource poll")
        .iter()
        .skip(2)
        .map(|span| {
            let links = span.links.iter();
            links.map(|link| link.span_context.span_id()).collect()
        })
        .collect();
    assert_eq!(got, [vec![], vec![checks[1].span_context.span_id()]]);
}

/// A request that meets a time limit has a status in the duration metric, as in semaphore: the 400 it is answered with
/// when its body did not arrive, else the 200 the writer of semaphore starts with. A request that is dropped without an
/// answer has the 400 when its body was not read to the end.
#[tokio::test(start_paused = true)]
async fn a_cut_request_has_a_status_in_the_duration_metric() {
    struct Case {
        name: &'static str,
        request: &'static str,
        answer: &'static str,
        want: (u64, &'static str),
    }
    let cases = [
        Case {
            name: "the body does not arrive within the read limit",
            request: "POST /stuck HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nabc",
            answer: "HTTP/1.1 400 Bad Request",
            want: (1, "400"),
        },
        Case {
            name: "the answer is not written within the write limit",
            request: "POST /stuck HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\n\r\nabc",
            answer: "",
            want: (1, "200"),
        },
        Case {
            name: "cut before the body was read, with no answer",
            request: "POST /unread HTTP/1.1\r\nHost: x\r\nContent-Length: 10\r\n\r\nabc",
            answer: "",
            want: (1, "400"),
        },
    ];
    for case in cases {
        let metrics = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_reader(PeriodicReader::builder(metrics.clone()).build())
            .build();
        let tracer = OtelTracer::with_simple_exporter(
            &Settings::from_bootstrap(None, "v1", Variables::default()),
            InMemorySpanExporter::default(),
        )
        .with_meter_provider(&provider);
        let shared: SharedTracer = Arc::new(tracer);
        let routes = Router::new()
            .route(
                "/stuck",
                post(|_body: axum::body::Bytes| async { std::future::pending::<()>().await }),
            )
            .route(
                "/unread",
                post(|| async { std::future::pending::<()>().await }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(serve_any(
            listener,
            Traced::new(routes, shared),
            None,
            Limits::api(false, DEFAULT_DRAIN),
            async {
                let _ = stopped.await;
            },
        ));
        let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
        client.write_all(case.request.as_bytes()).await.unwrap();
        let mut answer = Vec::new();
        let _ = client.read_to_end(&mut answer).await;
        let answer = String::from_utf8_lossy(&answer);
        assert_eq!(
            answer.split("\r\n").next(),
            Some(case.answer),
            "{}",
            case.name
        );
        drop(stop);
        server.await.unwrap().unwrap();

        provider.force_flush().unwrap();
        let mut got = Vec::new();
        for batch in metrics.get_finished_metrics().unwrap() {
            for scope in batch.scope_metrics() {
                for metric in scope.metrics() {
                    let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = metric.data()
                    else {
                        panic!("{}: not a histogram", case.name);
                    };
                    for point in histogram.data_points() {
                        let status = point
                            .attributes()
                            .find(|kv| kv.key.as_str() == "http.response.status_code")
                            .map(|kv| kv.value.to_string());
                        got.push((point.count(), status));
                    }
                }
            }
        }
        let want = (case.want.0, Some(case.want.1.to_owned()));
        assert_eq!(got, vec![want], "{}", case.name);
    }
}

/// Semaphore `runSchedule`: a tick that found a change has its own root span, a tick without has none.
#[tokio::test]
async fn a_schedule_tick_has_a_root_span_only_when_it_found_a_change() {
    let (_app, exporter, tracer) = app(true, &[]);
    let tracer: SharedTracer = tracer;
    let flags = semaffore_testhelpers::flags(
        "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - date: 2030-01-01T12:00:00Z\n      defaultRule: {variation: b}\n",
    )
    .expect("flags");
    let set = semaffore_testhelpers::flag_set(
        "a".to_owned(),
        Vec::new(),
        (flags.0, semaffore_eval::Queries::default()),
        "1".to_owned(),
        Arc::default(),
    );
    let registry = Registry::new();
    let feed = Arc::new(ChangeFeed::new());
    registry.tell_changes(Arc::<ChangeFeed>::clone(&feed));
    registry.store(Snapshot::new(vec![set]));
    let _lane = feed.subscribe(Transport::Sse);
    let mut schedule = Schedule::default();
    let mut tick = |at: &str| {
        let now = at.parse().expect("time");
        tick_once(&mut schedule, &registry, now, Some(&tracer));
        exporter.get_finished_spans().expect("spans")
    };
    assert!(tick("2030-01-01T11:00:00Z").is_empty(), "the first tick");
    assert!(tick("2030-01-01T11:00:01Z").is_empty(), "nothing passed");
    let spans = tick("2030-01-01T12:00:01Z");
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name, "schedule tick");
    assert_eq!(
        spans[0].parent_span_id,
        opentelemetry::trace::SpanId::INVALID
    );
    assert_eq!(
        attr(&spans[0], "semaphore.work").as_deref(),
        Some("background")
    );
    assert_eq!(tick("2030-01-01T12:00:02Z").len(), 1, "told once");
}
