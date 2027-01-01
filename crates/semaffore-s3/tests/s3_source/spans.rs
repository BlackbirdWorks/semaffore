//! The client spans of the S3 calls of a flag source pass, against a scripted S3 server (Go `TestS3Store_Spans`).

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::common::{answer, connection, file_credentials, source_of};
use opentelemetry::trace::{SpanId, SpanKind, Status};
use opentelemetry_sdk::trace::{InMemorySpanExporter, SpanData};
use rstest::rstest;
use semaffore_config::Sampler;
use semaffore_core::{Awaited, Component, PassTrace, SharedTracer, Source, SourceError, SpanEnd};
use semaffore_otel::{OtelTracer, Settings, Variables};
use semaffore_s3::S3Source;
use tokio::sync::Barrier;

/// The source of a scripted server that answers one request per step, over a bucket whose name no span may show.
async fn source(steps: &[(u16, &str)]) -> S3Source {
    let steps = steps
        .iter()
        .map(|(status, body)| answer(*status, "ETag: \"e\"\r\n", body))
        .collect();
    let endpoint = crate::common::server(steps).await.0;
    let mut settings = connection(&endpoint, &file_credentials());
    settings.bucket = Some("hidden-bucket".to_owned());
    source_of(&settings).await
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

const LISTING: &str = "<ListBucketResult></ListBucketResult>";
const DENIED: &str = "<Error><Code>AccessDenied</Code><Message>hidden-text</Message></Error>";
const INTERNAL: &str = "<Error><Code>InternalError</Code></Error>";

#[rstest]
#[case::get_object(Call::Read, &[(200, "hidden-content")], "GetObject", Status::Ok)]
#[case::get_object_retried_once_is_still_one_span(
    Call::Read, &[(500, INTERNAL), (200, "hidden-content")], "GetObject", Status::Ok
)]
#[case::list_objects_v2(Call::List, &[(200, LISTING)], "ListObjectsV2", Status::Ok)]
#[case::a_denied_request_ends_its_span_with_an_error(
    Call::Read, &[(403, DENIED)], "GetObject", Status::error("")
)]
#[case::a_denied_listing_ends_its_span_with_an_error(
    Call::List, &[(403, DENIED)], "ListObjectsV2", Status::error("")
)]
#[tokio::test]
async fn with_pass_trace(
    #[case] call: Call,
    #[case] steps: &[(u16, &str)],
    #[case] method: &str,
    #[case] status: Status,
) {
    let exporter = InMemorySpanExporter::default();
    let otel = tracer(&exporter);
    let pass = PassTrace::default();
    let shared: SharedTracer = Arc::<OtelTracer>::clone(&otel);
    let followed = pass.follow(shared);
    let store = source(steps).await.with_pass_trace(pass.clone());

    let mut root = followed.background(Component::FlagSource, "poll");
    match call {
        Call::List => drop(store.list("hidden-prefix").await),
        Call::Read => drop(store.read("hidden-key").await),
    }
    root.finish(SpanEnd::default());
    assert!(!pass.current().is_on(), "the pass ended");

    let spans = exporter.get_finished_spans().unwrap();
    let named = |name: &str| spans.iter().find(|span| span.name == name).cloned();
    let root = named("flagsource poll").unwrap();
    assert_eq!(spans.len(), 2, "{spans:?}");
    let span = named(&format!("S3.{method}")).unwrap();
    assert_eq!(
        (
            span.span_kind.clone(),
            span.parent_span_id,
            span.span_context.trace_id(),
            span.status.clone(),
            attributes(&span),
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
    );
    let text = format!("{:?} {:?}", span.events, span.status);
    assert!(!text.contains("hidden"), "{text}");
}

const fn denied() -> SourceError {
    SourceError::Denied
}

fn failed() -> SourceError {
    SourceError::failed("service")
}

/// What an error answer is (Go `classifyS3`): a client error is the store's refusal of that object or listing, unless the
/// service names a throttle or a signature that will be good again; a missing bucket is a refusal too, not a missing key.
#[rstest]
#[case::access_denied(403, "AccessDenied", denied(), denied())]
#[case::another_client_error(400, "InvalidRequest", denied(), denied())]
#[case::a_missing_bucket(404, "NoSuchBucket", denied(), denied())]
#[case::a_404_that_names_no_bucket(
    404,
    "NoSuchKey",
    SourceError::NotFound,
    SourceError::failed("bucket not found")
)]
#[case::a_bucket_of_another_region(301, "PermanentRedirect", denied(), denied())]
#[case::a_301_without_that_code(301, "Other", denied(), denied())]
#[case::a_308(308, "Other", denied(), denied())]
#[case::the_redirect_code_with_another_status(307, "PermanentRedirect", denied(), denied())]
#[case::a_temporary_redirect(307, "Other", failed(), failed())]
#[case::an_expired_token(400, "ExpiredToken", failed(), failed())]
#[case::a_skewed_clock(403, "RequestTimeTooSkewed", failed(), failed())]
#[case::a_throttle_code(400, "Throttling", failed(), failed())]
#[case::too_many_requests(429, "Other", failed(), failed())]
#[case::a_server_error(500, "InternalError", failed(), failed())]
#[tokio::test]
async fn an_error_answer_is_a_refusal_a_miss_or_a_failure(
    #[case] status: u16,
    #[case] code: &str,
    #[case] read: SourceError,
    #[case] list: SourceError,
) {
    let body = format!("<Error><Code>{code}</Code></Error>");
    // one answer for each attempt of the SDK
    let steps = [(status, body.as_str()); 3];
    // a refused listing is told as `denied()` when it names the code of the answer
    let plain = |error: SourceError| match error {
        SourceError::ListingDenied { answer } if answer == code => denied(),
        other => other,
    };
    let got = (
        source(&steps).await.read("hidden-key").await.err(),
        source(&steps)
            .await
            .list("hidden-prefix")
            .await
            .err()
            .map(plain),
    );
    assert_eq!(got, (Some(read), Some(list)));
}

/// Each flag source place is a lane in its own task, and the S3 sources share one [`PassTrace`]: two passes that run
/// at the same time keep their own calls, also after the other one ended.
#[rstest]
#[tokio::test]
async fn two_passes_at_once_keep_their_own_calls() {
    let exporter = InMemorySpanExporter::default();
    let pass = PassTrace::default();
    let shared: SharedTracer = tracer(&exporter);
    let followed = pass.follow(shared);
    let steps = [(200, LISTING), (200, "hidden-content"), (200, LISTING)];
    let store = Arc::new(source(&steps).await.with_pass_trace(pass));
    let turn = Arc::new(Barrier::new(2));

    let (tracer_a, store_a, turn_a) = (
        Arc::<dyn semaffore_core::Tracer>::clone(&followed),
        Arc::<S3Source>::clone(&store),
        Arc::<Barrier>::clone(&turn),
    );
    // the exporter forgets its spans when the tracer is dropped, so one handle stays until they are read
    let tracer_b = Arc::<dyn semaffore_core::Tracer>::clone(&followed);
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
#[rstest]
#[case::a_listing_stops_at_the_page_that_passes_its_key_bound(1, &["p/a", "p/b"])]
#[case::a_listing_within_its_bound_is_read_to_the_end(10, &["p/a", "p/b", "p/c"])]
#[tokio::test]
async fn list_bounded(#[case] bound: usize, #[case] want: &[&str]) {
    const FIRST: &str = "<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>p/a</Key>\
        <ETag>e</ETag></Contents><NextContinuationToken>1</NextContinuationToken></ListBucketResult>";
    const SECOND: &str = "<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>p/b</Key>\
        <ETag>e</ETag></Contents><NextContinuationToken>2</NextContinuationToken></ListBucketResult>";
    const LAST: &str =
        "<ListBucketResult><Contents><Key>p/c</Key><ETag>e</ETag></Contents></ListBucketResult>";
    // a third request past the bound would list `p/c`
    let store = source(&[(200, FIRST), (200, SECOND), (200, LAST)]).await;
    let (found, paged) = store.list_bounded("p/", bound).await;
    let keys: Vec<String> = found.unwrap().into_iter().map(|o| o.key).collect();
    assert_eq!(
        (keys, paged),
        (want.iter().map(|k| (*k).to_owned()).collect(), true)
    );
}

/// The start-up check runs in no pass: its span is the root of a trace of its own, without `semaphore.work`.
#[rstest]
#[case::passed(200, Status::Ok)]
#[case::refused(403, Status::error(""))]
#[tokio::test]
async fn check(#[case] answered: u16, #[case] status: Status) {
    let exporter = InMemorySpanExporter::default();
    let pass = PassTrace::default();
    let shared: SharedTracer = tracer(&exporter);
    let _followed = pass.follow(shared);
    let store = source(&[(answered, "")]).await.with_pass_trace(pass);

    let _told = store.check().await;

    let spans = exporter.get_finished_spans().unwrap();
    let told: Vec<_> = spans
        .iter()
        .map(|span| {
            (
                span.name.as_ref(),
                span.span_kind.clone(),
                span.parent_span_id == SpanId::INVALID,
                span.status.clone(),
                attributes(span),
            )
        })
        .collect();
    let attributes = [
        ("rpc.method", "HeadBucket"),
        ("rpc.service", "S3"),
        ("rpc.system", "aws-api"),
    ]
    .map(|(k, v)| (k.to_owned(), v.to_owned()));
    assert_eq!(
        told,
        [(
            "S3.HeadBucket",
            SpanKind::Client,
            true,
            status,
            BTreeMap::from(attributes)
        )]
    );
}
