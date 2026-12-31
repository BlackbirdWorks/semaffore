//! Export-state log parity tests (port of Go `export_state_test.go`).
#![cfg(test)]

pub mod common;

use semaffore_testhelpers::LogBuffer;
use semaffore_testhelpers::ManualTicker;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::metrics::Temporality;
use opentelemetry_sdk::metrics::data::ResourceMetrics;
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::trace::{SpanData, SpanExporter};
use rstest::rstest;
use semaffore_core::{Component, Elapsed, Tracer};
use semaffore_otel::export_state::{Observed, StateMetricExporter, StateSpanExporter};
use semaffore_otel::{OtelTracer, Settings};

#[derive(Debug)]
struct FlakyExporter {
    down: Arc<AtomicBool>,
}

impl SpanExporter for FlakyExporter {
    fn export(&self, _batch: Vec<SpanData>) -> impl Future<Output = OTelSdkResult> + Send {
        let result = if self.down.load(Ordering::SeqCst) {
            Err(OTelSdkError::InternalFailure("collector down".to_owned()))
        } else {
            Ok(())
        };
        std::future::ready(result)
    }
}

impl PushMetricExporter for FlakyExporter {
    fn export(&self, _metrics: &ResourceMetrics) -> impl Future<Output = OTelSdkResult> + Send {
        let result = if self.down.load(Ordering::SeqCst) {
            Err(OTelSdkError::InternalFailure("collector down".to_owned()))
        } else {
            Ok(())
        };
        std::future::ready(result)
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }

    fn temporality(&self) -> Temporality {
        Temporality::Cumulative
    }
}

fn dummy_span() -> Vec<SpanData> {
    let mem = opentelemetry_sdk::trace::InMemorySpanExporter::default();
    let settings = common::settings();
    let tracer = OtelTracer::with_simple_exporter(&settings, mem.clone());
    drop(tracer.background(Component::FlagSource, "poll"));
    mem.get_finished_spans().unwrap()
}

#[derive(Clone, Copy)]
enum SignalKind {
    Traces,
    Metrics,
}

/// The lines of one signal.
struct Lines {
    first: &'static str,
    fail: &'static str,
    recover: &'static str,
    count: &'static str,
}

async fn export_once(
    kind: SignalKind,
    spans: &StateSpanExporter<FlakyExporter>,
    metrics: &StateMetricExporter<FlakyExporter>,
    batch: &[SpanData],
    resource_metrics: &ResourceMetrics,
) -> OTelSdkResult {
    match kind {
        SignalKind::Traces => spans.export(batch.to_vec()).await,
        SignalKind::Metrics => metrics.export(resource_metrics).await,
    }
}

#[rstest]
#[case::trace_export_transitions_and_reminder(
    SignalKind::Traces,
    Lines {
        first: "trace export delivered its first batch",
        fail: "trace export is failing: spans are dropped until it recovers",
        recover: "trace export recovered",
        count: "spans=1",
    }
)]
#[case::metric_export_transitions_and_reminder(
    SignalKind::Metrics,
    Lines {
        first: "metric export delivered its first batch",
        fail: "metric export is failing: metrics are dropped until it recovers",
        recover: "metric export recovered",
        count: "items=1",
    }
)]
#[tokio::test]
async fn export_state_transitions_and_15_minute_reminder(
    #[case] signal: SignalKind,
    #[case] lines: Lines,
) {
    let log = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let batch = dummy_span();
    let resource_metrics = ResourceMetrics::default();
    let down = Arc::new(AtomicBool::new(false));
    let clock = Arc::new(ManualTicker::default());
    let clock_port: Arc<dyn Elapsed> = Arc::<ManualTicker>::clone(&clock);
    let spans = StateSpanExporter::with_clock(
        FlakyExporter {
            down: Arc::clone(&down),
        },
        Arc::new(Observed::default()),
        Arc::clone(&clock_port),
    );
    let metrics = StateMetricExporter::with_clock(
        FlakyExporter {
            down: Arc::clone(&down),
        },
        Arc::new(Observed::default()),
        clock_port,
    );
    let send = || export_once(signal, &spans, &metrics, &batch, &resource_metrics);

    log.clear();
    assert!(send().await.is_ok());
    assert!(send().await.is_ok());
    let first = log.text();
    assert_eq!(first.matches(lines.first).count(), 1, "{first}");
    assert!(first.contains(lines.count), "{first}");

    log.clear();
    down.store(true, Ordering::SeqCst);
    for _ in 0..50 {
        assert!(send().await.is_ok());
    }
    let failed = log.text();
    assert_eq!(failed.matches(lines.fail).count(), 1, "{failed}");
    assert!(failed.contains("failedBatches=1"), "{failed}");
    assert!(!failed.contains("httpStatus"), "{failed}");
    assert!(!failed.contains("collector down"), "{failed}");

    clock.advance(Duration::from_mins(15));
    assert!(send().await.is_ok());
    let reminded = log.text();
    assert_eq!(reminded.matches(lines.fail).count(), 2, "{reminded}");
    assert!(reminded.contains("failedBatches=51"), "{reminded}");

    log.clear();
    down.store(false, Ordering::SeqCst);
    assert!(send().await.is_ok());
    assert!(send().await.is_ok());
    let recovered = log.text();
    assert_eq!(recovered.matches(lines.recover).count(), 1, "{recovered}");
    assert!(recovered.contains("failedBatches=51"), "{recovered}");
    assert!(recovered.contains(lines.count), "{recovered}");
    assert!(!recovered.contains(lines.first), "{recovered}");
}

// one process for each row: the exporter logs from a thread of its own, so the subscriber is the process-wide one
#[rstest]
#[case::status_404_is_logged_without_url_or_body("404 Not Found", "httpStatus=404")]
#[case::status_401_is_logged_without_url_or_body("401 Unauthorized", "httpStatus=401")]
fn http_error_status_is_logged_without_collector_url_or_body(
    #[case] status_line: &'static str,
    #[case] want_field: &str,
) {
    if !common::own_process() {
        return;
    }
    let log = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_ansi(false)
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let (endpoint, rx, handle) = common::collector(status_line, "secret-body!");
    let settings = Settings {
        endpoint: Some(endpoint.clone()),
        ..common::settings()
    };
    let tracer = OtelTracer::otlp(&settings).unwrap();
    drop(tracer.background(Component::FlagSource, "poll"));
    let _ = tracer.shutdown(Duration::from_secs(5));
    assert!(
        rx.recv_timeout(semaffore_testhelpers::test_timeout())
            .is_ok()
    );
    handle.join().unwrap();

    let text = log.text();
    assert_eq!(
        text.matches("trace export is failing: spans are dropped until it recovers")
            .count(),
        1,
        "{text}"
    );
    assert!(text.contains(want_field), "{text}");
    assert!(!text.contains("secret-body!"), "{text}");
    assert!(!text.contains(&endpoint), "{text}");
}
