//! The caller's trace in each header format of `OTEL_PROPAGATORS`, through the server span.
#![cfg(test)]

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::routing::post;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use rstest::rstest;
use semaffore_core::SharedTracer;
use semaffore_http::Traced;
use semaffore_otel::{OtelTracer, Settings, Variables};
use tower::ServiceExt;

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT: &str = "00f067aa0ba902b7";
const OTHER_TRACE: &str = "0af7651916cd43dd8448eb211c80319c";
const OTHER_PARENT: &str = "b7ad6b7169203331";

const W3C: (&str, &str) = (
    "traceparent",
    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
);
const SINGLE: (&str, &str) = ("b3", "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1");
const MULTI: &[(&str, &str)] = &[
    ("X-B3-TraceId", TRACE),
    ("X-B3-SpanId", PARENT),
    ("X-B3-Sampled", "1"),
];
const OTHER_B3: (&str, &str) = ("b3", "0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-1");

/// The trace and the parent of the server span, and those it links to.
#[derive(Debug, PartialEq)]
struct Seen {
    parent: Option<(String, String)>,
    link: Option<(String, String)>,
}

async fn seen(format: &str, trusted: bool, headers: &[(&str, &str)]) -> Seen {
    let exporter = InMemorySpanExporter::default();
    let settings = Settings {
        endpoint: None,
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: trusted,
        version: "test".to_owned(),
        ca_pem: None,
        variables: Variables::read(|name| (name == "OTEL_PROPAGATORS").then(|| format.to_owned())),
    };
    let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings,
        exporter.clone(),
    ));
    let routes = Router::new().route("/evaluate", post(|| async { StatusCode::OK }));
    let app = Traced::new(routes, Arc::clone(&tracer));
    let mut request = Request::builder().method("POST").uri("/evaluate");
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    app.oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let spans = exporter.get_finished_spans().unwrap();
    let span = spans.first().unwrap();
    let trace = span.span_context.trace_id().to_string();
    let parent = span.parent_span_id.to_string();
    Seen {
        parent: (parent != "0000000000000000").then_some((trace, parent)),
        link: span.links.iter().next().map(|link| {
            (
                link.span_context.trace_id().to_string(),
                link.span_context.span_id().to_string(),
            )
        }),
    }
}

const CALLER: Option<(&str, &str)> = Some((TRACE, PARENT));
const OTHER: Option<(&str, &str)> = Some((OTHER_TRACE, OTHER_PARENT));

/// A trusted caller's span is the parent, an untrusted one's is a link; a malformed header starts a new trace. With two
/// formats in one request, the one named last in `OTEL_PROPAGATORS` wins.
#[rstest]
#[case::tracecontext("tracecontext", &[W3C], CALLER)]
#[case::b3("b3", &[SINGLE], CALLER)]
#[case::b3multi("b3multi", MULTI, CALLER)]
#[case::b3_reads_the_multi_headers("b3", MULTI, CALLER)]
#[case::b3_named_last("tracecontext,b3", &[W3C, OTHER_B3], OTHER)]
#[case::tracecontext_named_last("b3,tracecontext", &[W3C, OTHER_B3], CALLER)]
#[case::traceparent_beside_b3_that_is_absent("tracecontext,b3", &[W3C], CALLER)]
#[case::a_format_that_is_not_named("tracecontext", &[SINGLE], None)]
#[case::malformed("b3", &[("b3", "nothing-like-it")], None)]
#[tokio::test]
async fn caller_trace(
    #[case] format: &str,
    #[case] headers: &[(&str, &str)],
    #[case] want: Option<(&str, &str)>,
    #[values(true, false)] trusted: bool,
) {
    let want = want.map(|(trace, parent)| (trace.to_owned(), parent.to_owned()));
    let want = if trusted {
        Seen {
            parent: want,
            link: None,
        }
    } else {
        Seen {
            parent: None,
            link: want,
        }
    };
    assert_eq!(seen(format, trusted, headers).await, want);
}
