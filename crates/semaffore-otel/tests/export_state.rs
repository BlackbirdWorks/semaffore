//! Export-state log parity tests (port of Go `export_state_test.go`), and the wrappers `StateSpanExporter` and
//! `StateMetricExporter`: their constructors and what they pass through.
#![cfg(test)]

pub mod common;

use semaffore_testhelpers::LogBuffer;
use semaffore_testhelpers::ManualTicker;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use opentelemetry::Key;
use opentelemetry_http::HttpClient;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::metrics::Temporality;
use opentelemetry_sdk::metrics::data::ResourceMetrics;
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::trace::{SpanData, SpanExporter};
use rstest::rstest;
use semaffore_core::{Component, Elapsed, Tracer};
use semaffore_otel::export_state::{
    Observed, ObservingClient, StateMetricExporter, StateSpanExporter,
};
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

    let (endpoint, rx, handle) = common::collector(common::TRACES, status_line, "secret-body!");
    let settings = Settings {
        endpoint: Some(endpoint.clone()),
        ..common::settings()
    };
    let tracer = OtelTracer::otlp(&settings).unwrap();
    drop(tracer.background(Component::FlagSource, "poll"));
    let _ = tracer.shutdown(semaffore_testhelpers::test_timeout());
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

/// An inner exporter that answers as told and notes the resource it is given.
#[derive(Debug, Clone, Default)]
struct Inner {
    fails: bool,
    delta: bool,
    service: Arc<Mutex<Option<String>>>,
}

impl Inner {
    /// The answer of a call: an error that carries the bound it was given.
    fn answer(&self, bound: Duration) -> OTelSdkResult {
        if self.fails {
            return Err(OTelSdkError::Timeout(bound));
        }
        Ok(())
    }
}

impl SpanExporter for Inner {
    fn export(&self, _batch: Vec<SpanData>) -> impl Future<Output = OTelSdkResult> + Send {
        std::future::ready(self.answer(Duration::ZERO))
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.answer(timeout)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.answer(Duration::ZERO)
    }

    fn set_resource(&mut self, resource: &Resource) {
        let mut service = self.service.lock().unwrap_or_else(PoisonError::into_inner);
        *service = resource
            .get(&Key::from_static_str("service.name"))
            .map(|value| value.to_string());
    }
}

impl PushMetricExporter for Inner {
    fn export(&self, _metrics: &ResourceMetrics) -> impl Future<Output = OTelSdkResult> + Send {
        std::future::ready(self.answer(Duration::ZERO))
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.answer(Duration::ZERO)
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.answer(timeout)
    }

    fn temporality(&self) -> Temporality {
        if self.delta {
            Temporality::Delta
        } else {
            Temporality::Cumulative
        }
    }
}

fn span_wrapper(inner: Inner) -> StateSpanExporter<Inner> {
    StateSpanExporter::new(inner, Arc::new(Observed::default()))
}

fn metric_wrapper(inner: Inner) -> StateMetricExporter<Inner> {
    StateMetricExporter::new(inner, Arc::new(Observed::default()))
}

/// The bound of the answer when the inner exporter failed with a timeout.
fn bound_of(answer: &OTelSdkResult) -> Option<Duration> {
    match answer {
        Err(OTelSdkError::Timeout(bound)) => Some(*bound),
        Ok(()) | Err(_) => None,
    }
}

/// The log of this test, and the guard that keeps it.
fn captured() -> (LogBuffer, tracing::subscriber::DefaultGuard) {
    let log = LogBuffer::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_ansi(false)
        .finish();
    let guard = tracing::subscriber::set_default(subscriber);
    (log, guard)
}

// want: the warnings and the recoveries that are logged
#[rstest]
#[case::healthy(&[false, false], (0, 0))]
#[case::failing_is_told_once(&[true, true], (1, 0))]
#[case::a_recovery_is_told(&[true, false], (1, 1))]
#[tokio::test]
async fn state_span_exporter_new(#[case] downs: &[bool], #[case] want: (usize, usize)) {
    let (log, _guard) = captured();
    let down = Arc::new(AtomicBool::new(false));
    let exporter = StateSpanExporter::new(
        FlakyExporter {
            down: Arc::clone(&down),
        },
        Arc::new(Observed::default()),
    );
    for state in downs {
        down.store(*state, Ordering::SeqCst);
        assert!(exporter.export(Vec::new()).await.is_ok());
    }
    let text = log.text();
    assert_eq!(
        (
            text.matches("trace export is failing").count(),
            text.matches("trace export recovered").count()
        ),
        want,
        "{text}"
    );
}

#[rstest]
#[case::healthy(&[false, false], (0, 0))]
#[case::failing_is_told_once(&[true, true], (1, 0))]
#[case::a_recovery_is_told(&[true, false], (1, 1))]
#[tokio::test]
async fn state_metric_exporter_new(#[case] downs: &[bool], #[case] want: (usize, usize)) {
    let (log, _guard) = captured();
    let down = Arc::new(AtomicBool::new(false));
    let exporter = StateMetricExporter::new(
        FlakyExporter {
            down: Arc::clone(&down),
        },
        Arc::new(Observed::default()),
    );
    for state in downs {
        down.store(*state, Ordering::SeqCst);
        assert!(exporter.export(&ResourceMetrics::default()).await.is_ok());
    }
    let text = log.text();
    assert_eq!(
        (
            text.matches("metric export is failing").count(),
            text.matches("metric export recovered").count()
        ),
        want,
        "{text}"
    );
}

#[rstest]
#[case::before_the_reminder_is_due(Duration::from_mins(14), 1)]
#[case::when_the_reminder_is_due(Duration::from_mins(15), 2)]
#[tokio::test]
async fn state_span_exporter_with_clock(#[case] wait: Duration, #[case] lines: usize) {
    let (log, _guard) = captured();
    let clock = Arc::new(ManualTicker::default());
    let exporter = StateSpanExporter::with_clock(
        Inner {
            fails: true,
            ..Inner::default()
        },
        Arc::new(Observed::default()),
        Arc::<ManualTicker>::clone(&clock),
    );
    assert!(exporter.export(Vec::new()).await.is_ok());
    clock.advance(wait);
    assert!(exporter.export(Vec::new()).await.is_ok());
    let text = log.text();
    assert_eq!(
        text.matches("trace export is failing").count(),
        lines,
        "{text}"
    );
}

#[rstest]
#[case::before_the_reminder_is_due(Duration::from_mins(14), 1)]
#[case::when_the_reminder_is_due(Duration::from_mins(15), 2)]
#[tokio::test]
async fn state_metric_exporter_with_clock(#[case] wait: Duration, #[case] lines: usize) {
    let (log, _guard) = captured();
    let clock = Arc::new(ManualTicker::default());
    let exporter = StateMetricExporter::with_clock(
        Inner {
            fails: true,
            ..Inner::default()
        },
        Arc::new(Observed::default()),
        Arc::<ManualTicker>::clone(&clock),
    );
    assert!(exporter.export(&ResourceMetrics::default()).await.is_ok());
    clock.advance(wait);
    assert!(exporter.export(&ResourceMetrics::default()).await.is_ok());
    let text = log.text();
    assert_eq!(
        text.matches("metric export is failing").count(),
        lines,
        "{text}"
    );
}

const ASKED: Duration = Duration::from_secs(7);

#[rstest]
#[case::the_inner_one_stops(false, None)]
#[case::the_inner_one_fails(true, Some(ASKED))]
fn span_exporter_shutdown_with_timeout(#[case] fails: bool, #[case] want: Option<Duration>) {
    let exporter = span_wrapper(Inner {
        fails,
        ..Inner::default()
    });
    let answer = exporter.shutdown_with_timeout(ASKED);
    assert_eq!(answer.is_ok(), !fails);
    assert_eq!(bound_of(&answer), want);
}

#[rstest]
#[case::the_inner_one_stops(false, None)]
#[case::the_inner_one_fails(true, Some(ASKED))]
fn metric_exporter_shutdown_with_timeout(#[case] fails: bool, #[case] want: Option<Duration>) {
    let exporter = metric_wrapper(Inner {
        fails,
        ..Inner::default()
    });
    let answer = exporter.shutdown_with_timeout(ASKED);
    assert_eq!(answer.is_ok(), !fails);
    assert_eq!(bound_of(&answer), want);
}

#[rstest]
#[case::the_inner_one_flushes(false, None)]
#[case::the_inner_one_fails(true, Some(Duration::ZERO))]
fn span_exporter_force_flush(#[case] fails: bool, #[case] want: Option<Duration>) {
    let exporter = span_wrapper(Inner {
        fails,
        ..Inner::default()
    });
    let answer = exporter.force_flush();
    assert_eq!(answer.is_ok(), !fails);
    assert_eq!(bound_of(&answer), want);
}

#[rstest]
#[case::the_inner_one_flushes(false, None)]
#[case::the_inner_one_fails(true, Some(Duration::ZERO))]
fn metric_exporter_force_flush(#[case] fails: bool, #[case] want: Option<Duration>) {
    let exporter = metric_wrapper(Inner {
        fails,
        ..Inner::default()
    });
    let answer = exporter.force_flush();
    assert_eq!(answer.is_ok(), !fails);
    assert_eq!(bound_of(&answer), want);
}

#[rstest]
#[case::a_service("relay")]
#[case::another_service("other")]
fn span_exporter_set_resource(#[case] name: &'static str) {
    let inner = Inner::default();
    let service = Arc::clone(&inner.service);
    let mut exporter = span_wrapper(inner);
    exporter.set_resource(&Resource::builder_empty().with_service_name(name).build());
    let seen = service.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(seen.as_deref(), Some(name));
}

#[rstest]
#[case::cumulative(false, Temporality::Cumulative)]
#[case::delta(true, Temporality::Delta)]
fn metric_exporter_temporality(#[case] delta: bool, #[case] want: Temporality) {
    let exporter = metric_wrapper(Inner {
        delta,
        ..Inner::default()
    });
    assert_eq!(exporter.temporality(), want);
}

/// The answer of a future that does its work when polled: the blocking client is called outside any runtime.
fn ready<T>(future: impl Future<Output = T>) -> Option<T> {
    match std::pin::pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(answer) => Some(answer),
        Poll::Pending => None,
    }
}

// earlier: an answer the same client got before; want: the status that the client passes on, and what the state line
// of the export then says of it
#[rstest]
#[case::not_found(None, "404 Not Found", 404, "httpStatus=404")]
#[case::redirect(None, "307 Temporary Redirect", 307, "error=\"redirect\"")]
#[case::delivered(Some("404 Not Found"), "200 OK", 200, "error=\"other\"")]
fn observing_client_new(
    #[case] earlier: Option<&'static str>,
    #[case] status_line: &'static str,
    #[case] status: u16,
    #[case] field: &str,
) {
    let inner = reqwest::blocking::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(semaffore_testhelpers::test_timeout())
        .build()
        .unwrap();
    let observed = Arc::new(Observed::default());
    let client = ObservingClient::new(inner, Arc::clone(&observed));
    let send = |status_line: &'static str| {
        let (endpoint, _head, handle) = common::collector("POST / ", status_line, "");
        let request = http::Request::post(endpoint)
            .body(bytes::Bytes::new())
            .unwrap();
        let response = ready(client.send_bytes(request)).unwrap().unwrap();
        handle.join().unwrap();
        response.status().as_u16()
    };
    if let Some(earlier) = earlier {
        send(earlier);
    }
    assert_eq!(send(status_line), status);

    // the exporter that shares what was seen tells it when a batch then fails
    let (log, _guard) = captured();
    let exporter = StateSpanExporter::new(
        Inner {
            fails: true,
            ..Inner::default()
        },
        observed,
    );
    assert!(ready(exporter.export(Vec::new())).unwrap().is_ok());
    let text = log.text();
    assert!(text.contains(field), "{text}");
    assert_eq!(text.contains("httpStatus"), status != 200, "{text}");
}
