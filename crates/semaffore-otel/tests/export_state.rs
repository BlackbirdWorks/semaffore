//! Export-state log parity tests (port of Go `export_state_test.go`).
#![cfg(test)]

use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use opentelemetry_sdk::error::{OTelSdkError, OTelSdkResult};
use opentelemetry_sdk::metrics::Temporality;
use opentelemetry_sdk::metrics::data::ResourceMetrics;
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::trace::{SpanData, SpanExporter};
use semaffore_core::ratelimit::Elapsed;
use semaffore_core::trace::{Component, Tracer};
use semaffore_otel::export_state::{Observed, StateMetricExporter, StateSpanExporter};
use semaffore_otel::{OtelTracer, Settings, Variables};
use tracing_subscriber::fmt::MakeWriter;

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Log {
    type Writer = Self;

    fn make_writer(&'a self) -> Self {
        self.clone()
    }
}

impl Log {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }

    fn clear(&self) {
        self.0.lock().unwrap().clear();
    }
}

#[derive(Default)]
struct ManualClock(AtomicU64);

impl ManualClock {
    fn advance(&self, by: Duration) {
        let nanos = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
        self.0.fetch_add(nanos, Ordering::SeqCst);
    }
}

impl Elapsed for ManualClock {
    fn elapsed(&self) -> Duration {
        Duration::from_nanos(self.0.load(Ordering::SeqCst))
    }
}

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
    let settings = Settings {
        endpoint: None,
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: Variables::default(),
    };
    let tracer = OtelTracer::with_simple_exporter(&settings, mem.clone());
    drop(tracer.background(Component::FlagSource, "poll"));
    mem.get_finished_spans().unwrap()
}

fn status_collector(
    status_line: &'static str,
) -> (String, mpsc::Receiver<()>, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let (tx, rx) = mpsc::sync_channel(1);
    let handle = std::thread::spawn(move || {
        let Ok((mut stream, _)) = listener.accept() else {
            return;
        };
        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
        let mut head = Vec::new();
        let mut byte = [0_u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            match stream.read(&mut byte) {
                Ok(1) => head.push(byte[0]),
                _ => break,
            }
        }
        let text = String::from_utf8_lossy(&head).into_owned();
        let len = text
            .lines()
            .find_map(|line| {
                line.to_ascii_lowercase()
                    .strip_prefix("content-length:")
                    .and_then(|v| v.trim().parse::<usize>().ok())
            })
            .unwrap_or(0);
        let mut body = vec![0_u8; len];
        let _ = stream.read_exact(&mut body);
        let reply = format!(
            "HTTP/1.1 {status_line}\r\nContent-Length: 12\r\nConnection: close\r\n\r\nsecret-body!"
        );
        let _ = stream.write_all(reply.as_bytes());
        let _ = stream.flush();
        let _ = tx.try_send(());
    });
    (address, rx, handle)
}

#[derive(Clone, Copy)]
enum SignalKind {
    Traces,
    Metrics,
}

struct StateCase {
    name: &'static str,
    signal: SignalKind,
    first_msg: &'static str,
    fail_msg: &'static str,
    recover_msg: &'static str,
    count_field: &'static str,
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

async fn run_state_case(
    case: &StateCase,
    log: &Log,
    batch: &[SpanData],
    resource_metrics: &ResourceMetrics,
) {
    let name = case.name;
    let down = Arc::new(AtomicBool::new(false));
    let clock = Arc::new(ManualClock::default());
    let clock_port: Arc<dyn Elapsed> = Arc::<ManualClock>::clone(&clock);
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
    let send = || export_once(case.signal, &spans, &metrics, batch, resource_metrics);

    log.clear();
    assert!(send().await.is_ok(), "{name}");
    assert!(send().await.is_ok(), "{name}");
    let first = log.text();
    assert_eq!(first.matches(case.first_msg).count(), 1, "{name}: {first}");
    assert!(first.contains(case.count_field), "{name}: {first}");

    log.clear();
    down.store(true, Ordering::SeqCst);
    for _ in 0..50 {
        assert!(send().await.is_ok(), "{name}");
    }
    let failed = log.text();
    assert_eq!(failed.matches(case.fail_msg).count(), 1, "{name}: {failed}");
    assert!(failed.contains("failedBatches=1"), "{name}: {failed}");
    assert!(!failed.contains("httpStatus"), "{name}: {failed}");
    assert!(!failed.contains("collector down"), "{name}: {failed}");

    clock.advance(Duration::from_mins(15));
    assert!(send().await.is_ok(), "{name}");
    let reminded = log.text();
    assert_eq!(
        reminded.matches(case.fail_msg).count(),
        2,
        "{name}: {reminded}"
    );
    assert!(reminded.contains("failedBatches=51"), "{name}: {reminded}");

    log.clear();
    down.store(false, Ordering::SeqCst);
    assert!(send().await.is_ok(), "{name}");
    assert!(send().await.is_ok(), "{name}");
    let recovered = log.text();
    assert_eq!(
        recovered.matches(case.recover_msg).count(),
        1,
        "{name}: {recovered}"
    );
    assert!(
        recovered.contains("failedBatches=51"),
        "{name}: {recovered}"
    );
    assert!(recovered.contains(case.count_field), "{name}: {recovered}");
    assert!(!recovered.contains(case.first_msg), "{name}: {recovered}");
}

#[tokio::test]
async fn export_state_transitions_and_15_minute_reminder() {
    let cases = [
        StateCase {
            name: "trace export transitions and reminder",
            signal: SignalKind::Traces,
            first_msg: "trace export delivered its first batch",
            fail_msg: "trace export is failing: spans are dropped until it recovers",
            recover_msg: "trace export recovered",
            count_field: "spans=1",
        },
        StateCase {
            name: "metric export transitions and reminder",
            signal: SignalKind::Metrics,
            first_msg: "metric export delivered its first batch",
            fail_msg: "metric export is failing: metrics are dropped until it recovers",
            recover_msg: "metric export recovered",
            count_field: "items=1",
        },
    ];
    let log = Log::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_ansi(false)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let batch = dummy_span();
    let resource_metrics = ResourceMetrics::default();
    for case in &cases {
        run_state_case(case, &log, &batch, &resource_metrics).await;
    }
}

#[test]
fn http_error_status_is_logged_without_collector_url_or_body() {
    struct Case {
        name: &'static str,
        status_line: &'static str,
        want_field: &'static str,
    }
    let cases = [
        Case {
            name: "404 logs httpStatus=404 without url or body",
            status_line: "404 Not Found",
            want_field: "httpStatus=404",
        },
        Case {
            name: "401 logs httpStatus=401 without url or body",
            status_line: "401 Unauthorized",
            want_field: "httpStatus=401",
        },
    ];
    let log = Log::default();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(log.clone())
        .with_ansi(false)
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();

    for case in cases {
        log.clear();
        let (endpoint, rx, handle) = status_collector(case.status_line);
        let settings = Settings {
            endpoint: Some(endpoint.clone()),
            service_name: None,
            sampler: None,
            skip_paths: Vec::new(),
            trusted_caller: false,
            version: "test".to_owned(),
            ca_pem: None,
            variables: Variables::default(),
        };
        let tracer = OtelTracer::otlp(&settings).unwrap();
        drop(tracer.background(Component::FlagSource, "poll"));
        let _ = tracer.shutdown(Duration::from_secs(5));
        assert!(
            rx.recv_timeout(Duration::from_secs(5)).is_ok(),
            "{}",
            case.name
        );
        handle.join().unwrap();

        let text = log.text();
        assert_eq!(
            text.matches("trace export is failing: spans are dropped until it recovers")
                .count(),
            1,
            "{}: {text}",
            case.name
        );
        assert!(text.contains(case.want_field), "{}: {text}", case.name);
        assert!(!text.contains("secret-body!"), "{}: {text}", case.name);
        assert!(!text.contains(&endpoint), "{}: {text}", case.name);
    }
}
