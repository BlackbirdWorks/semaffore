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
use semaffore_core::usage::{UsageError, UsageLedger, UsageRecord, UsageSink};
use semaffore_otel::{OtelTracer, Settings};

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
}

impl UsageSink for Sink {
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
            }
        })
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
    }
}

async fn status_of(sink: Sink) -> Status {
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
    ledger.count("s", "a", 100);
    let task = Arc::clone(&flusher);
    // a spawned task, as the relay runs it: a panic ends the task, not the row
    let _ = tokio::spawn(async move { task.flush(&NoWait).await }).await;
    let spans = exporter.get_finished_spans().unwrap();
    assert_eq!(spans.len(), 1);
    spans[0].status.clone()
}

#[tokio::test]
async fn the_flush_span_status_follows_the_flush() {
    let rows = [
        ("writes", Sink::Writes, false),
        ("read-only", Sink::ReadOnly, true),
        ("refused", Sink::Refuses, true),
        ("panics", Sink::Panics, true),
    ];
    let mut tasks = Vec::new();
    for (name, sink, want_error) in rows {
        tasks.push(tokio::spawn(async move {
            (name, want_error, status_of(sink).await)
        }));
    }
    for task in tasks {
        let (name, want_error, status) = task.await.unwrap();
        assert_eq!(matches!(status, Status::Error { .. }), want_error, "{name}");
    }
}
