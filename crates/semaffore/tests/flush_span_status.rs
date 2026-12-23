//! The status of the `exporter flush` span follows the flush: a store that refuses or points at a read-only endpoint, or
//! a panic of the sink, is an error status (Go `flushSpan.end`); a flush that wrote is not.
#![cfg(test)]

use std::sync::Arc;
use std::time::Duration;

use opentelemetry::trace::Status;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use semaffore_core::flush::{FlushSettings, Flusher};
use semaffore_core::poll::Waiter;
use semaffore_core::source::BoxFuture;
use semaffore_core::trace::SharedTracer;
use semaffore_core::usage::{
    AttemptId, Settlement, UsageError, UsageLedger, UsageRecord, UsageSink,
};
use semaffore_otel::{OtelTracer, Settings};

/// One answer of one flag, counted as a published flag set counts it.
fn count(ledger: &UsageLedger, flag_set: &str, flag: &str, now: i64) {
    ledger
        .retain(flag_set, std::iter::once(flag))
        .count(flag, now);
}

struct NoWait;

impl Waiter for NoWait {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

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

impl UsageSink for Sink {
    fn kind(&self) -> &'static str {
        "valkey"
    }

    fn export<'a>(
        &'a self,
        _: &'a [UsageRecord],
        _: usize,
    ) -> BoxFuture<'a, Result<(), UsageError>> {
        let sink = *self;
        Box::pin(async move {
            match sink {
                Self::Writes => Ok(()),
                Self::ReadOnly => Err(UsageError::ReadOnly),
                Self::Refuses => Err(UsageError::Refused),
                Self::Panics => panic!("the sink double panics"),
                Self::Unsettled => Err(UsageError::Lost(AttemptId(1))),
                Self::Hangs => std::future::pending().await,
            }
        })
    }

    fn settle(&self, _: AttemptId) -> BoxFuture<'_, Settlement> {
        Box::pin(async { Settlement::Unknown })
    }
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
        Arc::new(sink),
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

#[tokio::test]
async fn the_flush_span_status_follows_the_flush() {
    struct Case {
        name: &'static str,
        sink: Sink,
        want_error: bool,
        want_panic_event: bool,
    }
    let cases = [
        Case {
            name: "writes",
            sink: Sink::Writes,
            want_error: false,
            want_panic_event: false,
        },
        Case {
            name: "read-only",
            sink: Sink::ReadOnly,
            want_error: true,
            want_panic_event: false,
        },
        Case {
            name: "refused",
            sink: Sink::Refuses,
            want_error: true,
            want_panic_event: false,
        },
        Case {
            name: "panics",
            sink: Sink::Panics,
            want_error: true,
            want_panic_event: true,
        },
    ];
    let mut tasks = Vec::new();
    for case in cases {
        tasks.push(tokio::spawn(async move {
            let span = flush_span_of(case.sink).await;
            (case, span)
        }));
    }
    for task in tasks {
        let (case, span) = task.await.unwrap();
        assert_eq!(span.name, "exporter flush", "{}", case.name);
        assert_eq!(attr_map(&span), want_attrs("1"), "{}", case.name);
        if case.want_error {
            assert_eq!(span.status, Status::error("flush failed"), "{}", case.name);
        } else {
            assert_eq!(span.status, Status::Unset, "{}", case.name);
        }
        if case.want_panic_event {
            assert_eq!(span.events.events.len(), 1, "{}", case.name);
            let event = &span.events.events[0];
            assert_eq!(event.name, "exception", "{}", case.name);
            let event_attrs: std::collections::BTreeMap<String, String> = event
                .attributes
                .iter()
                .map(|kv| (kv.key.as_str().to_owned(), kv.value.to_string()))
                .collect();
            assert_eq!(
                event_attrs.get("exception.type").map(String::as_str),
                Some("panic"),
                "{}",
                case.name
            );
            let rendered = format!("{span:?}");
            assert!(
                !rendered.contains("the sink double panics"),
                "{}: panic payload must not leak into span",
                case.name
            );
        } else {
            assert!(span.events.events.is_empty(), "{}", case.name);
        }
    }
}

/// A flush whose only work is a flag set that the store cannot settle sends nothing and is an error, as the flush that
/// parked it was.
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
        Arc::new(Sink::Unsettled),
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
        Arc::new(Sink::Hangs),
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
