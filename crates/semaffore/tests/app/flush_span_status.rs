//! The status of the `exporter flush` span follows the flush: a store that refuses or points at a read-only endpoint, or
//! a panic of the sink, is an error status (Go `flushSpan.end`); a flush that wrote is not.

use semaffore_testhelpers::count;
use semaffore_testhelpers::{MemoryUsageSink, NoWait};
use std::sync::Arc;

use opentelemetry::trace::Status;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use rstest::rstest;
use semaffore_core::{
    AttemptId, BoxFuture, FlushSettings, Flusher, Settlement, SharedTracer, UsageError,
    UsageLedger, UsageRecord, UsageSink,
};
use semaffore_otel::{OtelTracer, Settings};

#[derive(Clone, Copy)]
enum Sink {
    Writes,
    ReadOnly,
    Refuses,
    Panics,
    /// The answer of every write is lost and the store cannot say whether it was applied.
    Unsettled,
    /// Never answers, used to test shutdown cancellation.
    Hangs,
}

/// The one behaviour the shared sink has not: a write that panics.
struct Panics;

impl UsageSink for Panics {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        _: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        Box::pin(async { panic!("the sink double panics") })
    }
}

fn double(sink: Sink) -> Arc<dyn UsageSink> {
    let scripted = MemoryUsageSink::new();
    match sink {
        Sink::Writes => {}
        Sink::ReadOnly => scripted.fail(UsageError::ReadOnly),
        Sink::Refuses => scripted.fail(UsageError::Refused),
        Sink::Panics => return Arc::new(Panics),
        Sink::Unsettled => {
            scripted.fail(UsageError::Lost(AttemptId(1)));
            scripted.settles(Settlement::Unknown);
        }
        // never released, so no write is answered
        Sink::Hangs => drop(scripted.hold()),
    }
    Arc::new(scripted)
}

fn settings() -> Settings {
    Settings {
        endpoint: None,
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: semaffore_otel::Variables::default(),
    }
}

fn attr_map(
    span: &opentelemetry_sdk::trace::SpanData,
) -> std::collections::BTreeMap<String, String> {
    span.attributes
        .iter()
        .map(|kv| (kv.key.as_str().to_owned(), kv.value.to_string()))
        .collect()
}

fn want_attrs(events: &str) -> std::collections::BTreeMap<String, String> {
    [
        ("semaphore.work", "background"),
        ("semaphore.component", "exporter"),
        ("semaphore.exporter.name", "usage"),
        ("semaphore.exporter.kind", "valkey"),
        ("semaphore.exporter.events", events),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect()
}

async fn flush_span_of(sink: Sink) -> opentelemetry_sdk::trace::SpanData {
    let exporter = InMemorySpanExporter::default();
    let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings(),
        exporter.clone(),
    ));
    let ledger = Arc::new(UsageLedger::new());
    let flusher = Arc::new(Flusher::new(
        "usage",
        Arc::clone(&ledger),
        double(sink),
        FlushSettings::default(),
    ));
    flusher.set_tracer(tracer);
    count(&ledger, "s", "a", 100);
    let task = Arc::clone(&flusher);
    // a spawned task, as the relay runs it: a panic ends the task, not the row
    let _ = tokio::spawn(async move { task.flush(&NoWait).await }).await;
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    spans[0].clone()
}

#[rstest]
#[case::writes(Sink::Writes, Status::Unset, Vec::new())]
#[case::read_only(Sink::ReadOnly, Status::error("flush failed"), Vec::new())]
#[case::refused(Sink::Refuses, Status::error("flush failed"), Vec::new())]
#[case::panics(
    Sink::Panics,
    Status::error("flush failed"),
    vec![("exception".to_owned(), Some("panic".to_owned()))]
)]
#[tokio::test]
async fn the_flush_span_status_follows_the_flush(
    #[case] sink: Sink,
    #[case] status: Status,
    #[case] events: Vec<(String, Option<String>)>,
) {
    let span = flush_span_of(sink).await;
    assert_eq!(span.name, "exporter flush");
    assert_eq!(attr_map(&span), want_attrs("1"));
    assert_eq!(span.status, status);
    let got: Vec<(String, Option<String>)> = span
        .events
        .events
        .iter()
        .map(|event| {
            let kind = event
                .attributes
                .iter()
                .find(|kv| kv.key.as_str() == "exception.type")
                .map(|kv| kv.value.to_string());
            (event.name.to_string(), kind)
        })
        .collect();
    assert_eq!(got, events);
    let rendered = format!("{span:?}");
    assert!(
        !rendered.contains("the sink double panics"),
        "panic payload must not leak into span"
    );
}

/// A flush whose only work is a flag set that the store cannot settle sends nothing and is an error, as the flush that
/// parked it was.
#[rstest]
#[tokio::test]
async fn a_flush_blocked_by_an_unsettled_set_is_an_error() {
    let exporter = InMemorySpanExporter::default();
    let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings(),
        exporter.clone(),
    ));
    let ledger = Arc::new(UsageLedger::new());
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        double(Sink::Unsettled),
        FlushSettings::default(),
    );
    flusher.set_tracer(tracer);
    count(&ledger, "s", "a", 100);
    flusher.flush(&NoWait).await;
    // nothing new is owed: the second flush only asks the store about the parked chunk
    flusher.flush(&NoWait).await;
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 2);
    assert_eq!(attr_map(&spans[0]), want_attrs("1"));
    assert_eq!(attr_map(&spans[1]), want_attrs("0"));
    assert_eq!(spans[0].status, Status::error("flush failed"));
    assert_eq!(spans[1].status, Status::error("flush failed"));
}

/// A flush cut because the relay stops (future dropped) ends without an error status (Go `TestExporterFlush_CutStatus`).
#[rstest]
#[tokio::test]
async fn a_flush_cut_by_shutdown_is_no_error() {
    let exporter = InMemorySpanExporter::default();
    let tracer: SharedTracer = Arc::new(OtelTracer::with_simple_exporter(
        &settings(),
        exporter.clone(),
    ));
    let ledger = Arc::new(UsageLedger::new());
    let flusher = Flusher::new(
        "usage",
        Arc::clone(&ledger),
        double(Sink::Hangs),
        FlushSettings::default(),
    );
    flusher.set_tracer(tracer);
    count(&ledger, "s", "a", 100);
    {
        let mut fut = std::pin::pin!(flusher.flush(&NoWait));
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        assert!(matches!(
            fut.as_mut().poll(&mut cx),
            std::task::Poll::Pending
        ));
    }
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    assert_eq!(attr_map(&spans[0]), want_attrs("1"));
    assert_eq!(spans[0].status, Status::Unset);
    assert_eq!(spans[0].events.events.len(), 0);
}
