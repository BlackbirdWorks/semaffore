//! The client spans of the S3 calls of a flag source pass, against a scripted S3 server (Go `TestS3Store_Spans`).
#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;

use opentelemetry::trace::{SpanKind, Status};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SpanData};
use semaffore_config::{Bootstrap, Connection, Sampler};
use semaffore_core::source::{Source, SourceError};
use semaffore_core::trace::{Component, PassTrace, SharedTracer, SpanEnd};
use semaffore_otel::{OtelTracer, Settings, Variables};
use semaffore_s3::S3Source;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Barrier;

/// Answers one request per step, then closes the connection.
async fn server<B: AsRef<str> + Send + 'static>(steps: Vec<(u16, B)>) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        for (status, body) in steps {
            let body = body.as_ref();
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0; 1024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let read = stream.read(&mut chunk).await.unwrap();
                assert!(read > 0, "the request ended early");
                request.extend_from_slice(&chunk[..read]);
            }
            let answer = format!(
                "HTTP/1.1 {status} X\r\nETag: \"e\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(answer.as_bytes()).await.unwrap();
        }
    });
    format!("http://{address}")
}

async fn source(endpoint: &str, secret_file: &str) -> S3Source {
    let yaml = format!(
        "version: 2\nconnections:\n  store:\n    type: s3\n    bucket: hidden-bucket\n    \
         region: us-east-1\n    endpoint: {endpoint}\n    pathStyle: true\n    credentials:\n      type: static\n      \
         accessKeyId: {{fromFile: {secret_file}}}\n      secretAccessKey: {{fromFile: {secret_file}}}\n\
         flags:\n  apiKeys: []\n  sources:\n    - {{connection: store, key: hidden.json}}\n"
    );
    let bootstrap =
        Bootstrap::from_yaml_with(&yaml, &semaffore_config::Overrides::default()).unwrap();
    let Some(Connection::S3(s3)) = bootstrap.connections.get("store") else {
        panic!("no S3 connection");
    };
    S3Source::connect("store", s3, &|_| None).await.unwrap()
}

fn tracer(exporter: &InMemorySpanExporter) -> Arc<OtelTracer> {
    let settings = Settings {
        endpoint: None,
        service_name: None,
        sampler: Some(Sampler::AlwaysOn),
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: Variables::default(),
    };
    Arc::new(OtelTracer::with_simple_exporter(
        &settings,
        exporter.clone(),
    ))
}

#[derive(Clone, Copy)]
enum Call {
    List,
    Read,
}

fn attributes(span: &SpanData) -> BTreeMap<String, String> {
    span.attributes
        .iter()
        .map(|kv| (kv.key.to_string(), kv.value.to_string()))
        .collect()
}

#[tokio::test]
async fn each_operation_of_a_pass_is_one_client_span() {
    struct Case {
        name: &'static str,
        call: Call,
        steps: Vec<(u16, &'static str)>,
        want: (&'static str, &'static str, Status),
    }
    const LISTING: &str = "<ListBucketResult></ListBucketResult>";
    const DENIED: &str = "<Error><Code>AccessDenied</Code><Message>hidden-text</Message></Error>";
    const INTERNAL: &str = "<Error><Code>InternalError</Code></Error>";
    let cases = [
        Case {
            name: "GetObject",
            call: Call::Read,
            steps: vec![(200, "hidden-content")],
            want: ("S3.GetObject", "GetObject", Status::Ok),
        },
        Case {
            name: "GetObject retried once is still one span",
            call: Call::Read,
            steps: vec![(500, INTERNAL), (200, "hidden-content")],
            want: ("S3.GetObject", "GetObject", Status::Ok),
        },
        Case {
            name: "ListObjectsV2",
            call: Call::List,
            steps: vec![(200, LISTING)],
            want: ("S3.ListObjectsV2", "ListObjectsV2", Status::Ok),
        },
        Case {
            name: "a denied request ends its span with an error",
            call: Call::Read,
            steps: vec![(403, DENIED)],
            want: ("S3.GetObject", "GetObject", Status::error("")),
        },
        Case {
            name: "a denied listing ends its span with an error",
            call: Call::List,
            steps: vec![(403, DENIED)],
            want: ("S3.ListObjectsV2", "ListObjectsV2", Status::error("")),
        },
    ];
    // any value: the scripted server checks no signature
    let secret_file = concat!(env!("CARGO_TARGET_TMPDIR"), "/s3-spans-credential");
    std::fs::write(secret_file, "test").unwrap();
    for case in cases {
        let exporter = InMemorySpanExporter::default();
        let otel = tracer(&exporter);
        let pass = PassTrace::default();
        let shared: SharedTracer = Arc::<OtelTracer>::clone(&otel);
        let followed = pass.follow(shared);
        let store = source(&server(case.steps).await, secret_file)
            .await
            .with_pass_trace(pass.clone());

        let mut root = followed.background(Component::FlagSource, "poll");
        match case.call {
            Call::List => drop(store.list("hidden-prefix").await),
            Call::Read => drop(store.read("hidden-key").await),
        }
        root.finish(SpanEnd::default());
        assert!(!pass.current().is_on(), "{}: the pass ended", case.name);

        let spans = exporter.get_finished_spans().unwrap();
        let named = |name: &str| spans.iter().find(|span| span.name == name).cloned();
        let root = named("flagsource poll").unwrap();
        let (name, method, status) = case.want;
        assert_eq!(spans.len(), 2, "{}: {spans:?}", case.name);
        let call = named(name).unwrap_or_else(|| panic!("{}: no {name}", case.name));
        assert_eq!(
            (
                call.span_kind.clone(),
                call.parent_span_id,
                call.span_context.trace_id(),
                call.status.clone(),
                attributes(&call),
            ),
            (
                SpanKind::Client,
                root.span_context.span_id(),
                root.span_context.trace_id(),
                status,
                BTreeMap::from(
                    [
                        ("rpc.method", method),
                        ("rpc.service", "S3"),
                        ("rpc.system", "aws-api")
                    ]
                    .map(|(k, v)| (k.to_owned(), v.to_owned()))
                ),
            ),
            "{}",
            case.name
        );
        let text = format!("{:?} {:?}", call.events, call.status);
        assert!(!text.contains("hidden"), "{}: {text}", case.name);
    }
}

/// What an error answer is (Go `classifyS3`): a client error is the store's refusal of that object or listing, unless the
/// service names a throttle or a signature that will be good again; a missing bucket is a refusal too, not a missing key.
#[tokio::test]
async fn an_error_answer_is_a_refusal_a_miss_or_a_failure() {
    struct Case {
        name: &'static str,
        status: u16,
        code: &'static str,
        read: SourceError,
        list: SourceError,
    }
    let case = |name, status, code, read, list| Case {
        name,
        status,
        code,
        read,
        list,
    };
    let denied = || SourceError::Denied;
    let failed = || SourceError::failed("service");
    let cases = [
        case("access denied", 403, "AccessDenied", denied(), denied()),
        case(
            "another client error",
            400,
            "InvalidRequest",
            denied(),
            denied(),
        ),
        case("a missing bucket", 404, "NoSuchBucket", denied(), denied()),
        case(
            "a 404 that names no bucket",
            404,
            "NoSuchKey",
            SourceError::NotFound,
            SourceError::failed("bucket not found"),
        ),
        case(
            "a bucket of another region",
            301,
            "PermanentRedirect",
            denied(),
            denied(),
        ),
        case("a 301 without that code", 301, "Other", denied(), denied()),
        case("a 308", 308, "Other", denied(), denied()),
        case(
            "the redirect code with another status",
            307,
            "PermanentRedirect",
            denied(),
            denied(),
        ),
        case("a temporary redirect", 307, "Other", failed(), failed()),
        case("an expired token", 400, "ExpiredToken", failed(), failed()),
        case(
            "a skewed clock",
            403,
            "RequestTimeTooSkewed",
            failed(),
            failed(),
        ),
        case("a throttle code", 400, "Throttling", failed(), failed()),
        case("too many requests", 429, "Other", failed(), failed()),
        case("a server error", 500, "InternalError", failed(), failed()),
    ];
    let secret_file = concat!(env!("CARGO_TARGET_TMPDIR"), "/s3-errors-credential");
    std::fs::write(secret_file, "test").unwrap();
    for case in cases {
        let body = format!("<Error><Code>{}</Code></Error>", case.code);
        for (call, want) in [(Call::Read, case.read), (Call::List, case.list)] {
            // one answer for each attempt of the SDK
            let steps = vec![(case.status, body.clone()); 3];
            let store = source(&server(steps).await, secret_file).await;
            let got = match call {
                Call::Read => store.read("hidden-key").await.err(),
                Call::List => store.list("hidden-prefix").await.err(),
            };
            assert_eq!(got, Some(want), "{}", case.name);
        }
    }
}

/// Each flag source place is a lane in its own task, and the S3 sources share one [`PassTrace`]: two passes that run
/// at the same time keep their own calls, also after the other one ended.
#[tokio::test]
async fn two_passes_at_once_keep_their_own_calls() {
    const LISTING: &str = "<ListBucketResult></ListBucketResult>";
    let secret_file = concat!(
        env!("CARGO_TARGET_TMPDIR"),
        "/s3-spans-two-lanes-credential"
    );
    std::fs::write(secret_file, "test").unwrap();
    let exporter = InMemorySpanExporter::default();
    let pass = PassTrace::default();
    let shared: SharedTracer = tracer(&exporter);
    let followed = pass.follow(shared);
    let steps = vec![(200, LISTING), (200, "hidden-content"), (200, LISTING)];
    let store = Arc::new(
        source(&server(steps).await, secret_file)
            .await
            .with_pass_trace(pass),
    );
    let turn = Arc::new(Barrier::new(2));

    let (tracer_a, store_a, turn_a) = (
        Arc::<dyn semaffore_core::trace::Tracer>::clone(&followed),
        Arc::<S3Source>::clone(&store),
        Arc::<Barrier>::clone(&turn),
    );
    // the exporter forgets its spans when the tracer is dropped, so one handle stays until they are read
    let tracer_b = Arc::<dyn semaffore_core::trace::Tracer>::clone(&followed);
    let lists = tokio::spawn(async move {
        let mut root = tracer_a.background(Component::FlagSource, "a");
        turn_a.wait().await; // both passes are open
        turn_a.wait().await;
        drop(store_a.list("hidden-prefix").await);
        turn_a.wait().await; // the other lane reads
        turn_a.wait().await; // and its pass ends
        drop(store_a.list("hidden-prefix").await);
        root.finish(SpanEnd::default());
    });
    let reads = tokio::spawn(async move {
        turn.wait().await;
        let mut root = tracer_b.background(Component::FlagSource, "b");
        turn.wait().await;
        turn.wait().await;
        drop(store.read("hidden-key").await);
        root.finish(SpanEnd::default());
        turn.wait().await;
    });
    lists.await.unwrap();
    reads.await.unwrap();

    let spans = exporter.get_finished_spans().unwrap();
    let root = |name: &str| {
        let found = spans.iter().find(|span| span.name == name);
        found.unwrap().span_context.span_id()
    };
    let parents = |name: &str| -> Vec<_> {
        spans
            .iter()
            .filter(|span| span.name == name)
            .map(|span| span.parent_span_id)
            .collect()
    };
    let (a, b) = (root("flagsource a"), root("flagsource b"));
    assert_eq!(
        (parents("S3.ListObjectsV2"), parents("S3.GetObject")),
        (vec![a, a], vec![b])
    );
}

// semaphore `lane.list`: a listing that passes its key bound asks for no further page.
#[tokio::test]
async fn a_listing_stops_at_the_page_that_passes_its_key_bound() {
    const FIRST: &str = "<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>p/a</Key>\
        <ETag>e</ETag></Contents><NextContinuationToken>1</NextContinuationToken></ListBucketResult>";
    const SECOND: &str = "<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>p/b</Key>\
        <ETag>e</ETag></Contents><NextContinuationToken>2</NextContinuationToken></ListBucketResult>";
    // any value: the scripted server checks no signature
    let secret_file = concat!(env!("CARGO_TARGET_TMPDIR"), "/s3-bound-credential");
    std::fs::write(secret_file, "test").unwrap();
    // the server answers two requests only: a third one would fail the listing
    let store = source(
        &server(vec![(200, FIRST), (200, SECOND)]).await,
        secret_file,
    )
    .await;
    let (found, paged) = store.list_bounded("p/", 1).await;
    let keys: Vec<String> = found.unwrap().into_iter().map(|o| o.key).collect();
    assert_eq!(
        (keys, paged),
        (vec!["p/a".to_owned(), "p/b".to_owned()], true)
    );
}
