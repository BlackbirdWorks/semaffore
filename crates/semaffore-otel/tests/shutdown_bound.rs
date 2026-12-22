//! Tests for bounded telemetry shutdown and splitting the bound across traces and metrics.
#![cfg(test)]

use std::net::TcpListener;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use opentelemetry_sdk::metrics::InMemoryMetricExporter;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use semaffore_core::ratelimit::Elapsed;
use semaffore_core::trace::{Component, Tracer};
use semaffore_otel::{
    OtelTracer, RuntimeMetrics, Settings, ShutdownError, ShutdownOutcome, Variables,
    shutdown_bounded, shutdown_pair,
};
use semaffore_testhelpers::{ManualWaiter, scaled};

#[derive(Default)]
struct TestClock(AtomicU64);

impl TestClock {
    fn advance(&self, by: Duration) {
        let nanos = u64::try_from(by.as_nanos()).unwrap_or(u64::MAX);
        self.0.fetch_add(nanos, Ordering::SeqCst);
    }
}

impl Elapsed for TestClock {
    fn elapsed(&self) -> Duration {
        Duration::from_nanos(self.0.load(Ordering::SeqCst))
    }
}

struct PanickingClock;

impl Elapsed for PanickingClock {
    fn elapsed(&self) -> Duration {
        std::panic::resume_unwind(Box::new("simulated worker panic"))
    }
}

/// The SDK counts its deadlines on the wall clock: this one is so far away that only the injected waiter, never a
/// stalled machine, can end a shutdown against the silent collector.
const NEVER: Duration = Duration::from_hours(1);

/// How long a test waits for an event before it says the event never comes.
fn ceiling() -> Duration {
    scaled(Duration::from_secs(60))
}

fn settings(endpoint: Option<String>) -> Settings {
    Settings {
        endpoint,
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: Variables::default(),
    }
}

struct PairCase {
    name: &'static str,
    bound: Duration,
    traces: Option<(Duration, Result<(), &'static str>)>,
    metrics: Option<Result<(), &'static str>>,
    want_traces_bound: Option<Duration>,
    want_metrics_bound: Option<Duration>,
    want_result: (
        semaffore_otel::SignalShutdown,
        semaffore_otel::SignalShutdown,
    ),
}

fn pair_cases() -> [PairCase; 7] {
    [
        PairCase {
            name: "traces takes zero ms so metrics gets full bound",
            bound: Duration::from_millis(1000),
            traces: Some((Duration::ZERO, Ok(()))),
            metrics: Some(Ok(())),
            want_traces_bound: Some(Duration::from_millis(1000)),
            want_metrics_bound: Some(Duration::from_millis(1000)),
            want_result: (Some(Ok(())), Some(Ok(()))),
        },
        PairCase {
            name: "traces takes 400 ms so metrics gets 600 ms",
            bound: Duration::from_millis(1000),
            traces: Some((Duration::from_millis(400), Ok(()))),
            metrics: Some(Ok(())),
            want_traces_bound: Some(Duration::from_millis(1000)),
            want_metrics_bound: Some(Duration::from_millis(600)),
            want_result: (Some(Ok(())), Some(Ok(()))),
        },
        PairCase {
            name: "traces exceeds bound so metrics gets zero ms",
            bound: Duration::from_millis(1000),
            traces: Some((Duration::from_millis(1200), Ok(()))),
            metrics: Some(Ok(())),
            want_traces_bound: Some(Duration::from_millis(1000)),
            want_metrics_bound: Some(Duration::ZERO),
            want_result: (Some(Ok(())), Some(Ok(()))),
        },
        PairCase {
            name: "traces fails after 300 ms and metrics still runs with 700 ms",
            bound: Duration::from_millis(1000),
            traces: Some((Duration::from_millis(300), Err("trace failed"))),
            metrics: Some(Ok(())),
            want_traces_bound: Some(Duration::from_millis(1000)),
            want_metrics_bound: Some(Duration::from_millis(700)),
            want_result: (
                Some(Err(ShutdownError::Provider("trace failed".to_owned()))),
                Some(Ok(())),
            ),
        },
        PairCase {
            name: "traces absent so metrics gets full bound",
            bound: Duration::from_millis(1000),
            traces: None,
            metrics: Some(Ok(())),
            want_traces_bound: None,
            want_metrics_bound: Some(Duration::from_millis(1000)),
            want_result: (None, Some(Ok(()))),
        },
        PairCase {
            name: "metrics absent so traces gets full bound",
            bound: Duration::from_millis(1000),
            traces: Some((Duration::from_millis(200), Ok(()))),
            metrics: None,
            want_traces_bound: Some(Duration::from_millis(1000)),
            want_metrics_bound: None,
            want_result: (Some(Ok(())), None),
        },
        PairCase {
            name: "both absent",
            bound: Duration::from_millis(1000),
            traces: None,
            metrics: None,
            want_traces_bound: None,
            want_metrics_bound: None,
            want_result: (None, None),
        },
    ]
}

#[test]
fn shutdown_pair_splits_bound_with_injected_clock() {
    for case in pair_cases() {
        let clock = Arc::new(TestClock::default());
        let mut got_traces_bound = None;
        let mut got_metrics_bound = None;
        let traces_fn = case.traces.map(|(spent, outcome)| {
            let clock = Arc::clone(&clock);
            let seen = &mut got_traces_bound;
            move |left| {
                *seen = Some(left);
                clock.advance(spent);
                outcome.map_err(|msg| ShutdownError::Provider(msg.to_owned()))
            }
        });
        let metrics_fn = case.metrics.map(|outcome| {
            let seen = &mut got_metrics_bound;
            move |left| {
                *seen = Some(left);
                outcome.map_err(|msg| ShutdownError::Provider(msg.to_owned()))
            }
        });
        let result = shutdown_pair(traces_fn, metrics_fn, case.bound, clock.as_ref());
        assert_eq!(got_traces_bound, case.want_traces_bound, "{}", case.name);
        assert_eq!(got_metrics_bound, case.want_metrics_bound, "{}", case.name);
        assert_eq!(result, case.want_result, "{}", case.name);
    }
}

/// Start a TCP listener that accepts connections and stays silent until `release` is dropped.
fn silent_collector() -> (
    String,
    mpsc::Receiver<()>,
    mpsc::SyncSender<()>,
    std::thread::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let (accepted_tx, accepted_rx) = mpsc::sync_channel(1);
    let (release_tx, release_rx) = mpsc::sync_channel(1);
    let handle = std::thread::spawn(move || {
        listener.set_nonblocking(true).unwrap();
        let mut held = Vec::new();
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    held.push(stream);
                    let _ = accepted_tx.try_send(());
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    match release_rx.recv_timeout(Duration::from_millis(5)) {
                        Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
                        Err(mpsc::RecvTimeoutError::Timeout) => {}
                    }
                }
                Err(_) => break,
            }
        }
        drop(held);
    });
    (address, accepted_rx, release_tx, handle)
}

async fn run_silent_case(
    name: &str,
    with_metrics: bool,
    bound: Duration,
    clock: Arc<dyn Elapsed>,
    waiter: Arc<ManualWaiter>,
) -> ShutdownOutcome {
    let (endpoint, accepted_rx, release_tx, handle) = silent_collector();
    let cfg = Settings {
        // the exporter's own timeout (ten seconds by default) must not end the shutdown either
        variables: Variables::read(|name| {
            (name == "OTEL_EXPORTER_OTLP_TIMEOUT").then(|| NEVER.as_millis().to_string())
        }),
        ..settings(Some(endpoint))
    };
    let rt_handle = tokio::runtime::Handle::current();
    let (tracer, metrics) = tokio::task::spawn_blocking(move || {
        let tracer = Arc::new(OtelTracer::otlp(&cfg).unwrap());
        let metrics = with_metrics.then(|| RuntimeMetrics::otlp(&cfg, &rt_handle).unwrap());
        (tracer, metrics)
    })
    .await
    .unwrap();
    drop(tracer.background(Component::FlagSource, "poll"));
    let waiter_for_task = Arc::clone(&waiter);
    let task = tokio::spawn(async move {
        shutdown_bounded(
            Some(tracer),
            metrics,
            bound,
            clock,
            waiter_for_task.as_ref(),
        )
        .await
    });
    let accepted = tokio::task::spawn_blocking(move || accepted_rx.recv_timeout(ceiling())).await;
    assert!(
        matches!(accepted, Ok(Ok(()))),
        "{name}: silent collector never received a connection"
    );
    tokio::time::timeout(ceiling(), async {
        while waiter.waits() < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("shutdown_bounded never waited on the injected waiter");
    assert_eq!(waiter.delays(), vec![bound], "{name}");
    waiter.tick();
    let outcome = tokio::time::timeout(ceiling(), task)
        .await
        .expect("shutdown_bounded did not end at injected bound")
        .unwrap();
    drop(release_tx);
    tokio::task::spawn_blocking(move || handle.join())
        .await
        .unwrap()
        .unwrap();
    outcome
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_bounded_ends_at_injected_bound_against_silent_collector() {
    #[derive(Clone, Copy)]
    enum Mode {
        SilentTracesOnly,
        SilentTracesAndMetrics,
        FastInMemory,
        WorkerPanics,
    }
    struct Case {
        name: &'static str,
        mode: Mode,
        want: ShutdownOutcome,
    }
    let cases = [
        Case {
            name: "traces only against silent collector",
            mode: Mode::SilentTracesOnly,
            want: ShutdownOutcome::TimedOut,
        },
        Case {
            name: "traces and metrics against silent collector",
            mode: Mode::SilentTracesAndMetrics,
            want: ShutdownOutcome::TimedOut,
        },
        Case {
            name: "fast in-memory exporter completes before bound",
            mode: Mode::FastInMemory,
            want: ShutdownOutcome::Completed {
                traces: Some(Ok(())),
                metrics: Some(Ok(())),
            },
        },
        Case {
            name: "panicking shutdown worker reports WorkerFailed",
            mode: Mode::WorkerPanics,
            want: ShutdownOutcome::WorkerFailed,
        },
    ];
    for case in cases {
        let clock: Arc<dyn Elapsed> = Arc::new(TestClock::default());
        let waiter = Arc::new(ManualWaiter::new());
        let bound = NEVER;
        match case.mode {
            Mode::SilentTracesOnly | Mode::SilentTracesAndMetrics => {
                let with_metrics = matches!(case.mode, Mode::SilentTracesAndMetrics);
                let outcome = run_silent_case(case.name, with_metrics, bound, clock, waiter).await;
                assert_eq!(outcome, case.want, "{}", case.name);
            }
            Mode::FastInMemory => {
                let cfg = settings(None);
                let tracer = Arc::new(OtelTracer::with_simple_exporter(
                    &cfg,
                    InMemorySpanExporter::default(),
                ));
                let metrics = RuntimeMetrics::with_exporter(
                    &cfg,
                    InMemoryMetricExporter::default(),
                    None,
                    &tokio::runtime::Handle::current(),
                )
                .unwrap();
                drop(tracer.background(Component::FlagSource, "poll"));
                let outcome = tokio::time::timeout(
                    ceiling(),
                    shutdown_bounded(Some(tracer), Some(metrics), bound, clock, waiter.as_ref()),
                )
                .await
                .expect("in-memory shutdown did not finish");
                assert_eq!(outcome, case.want, "{}", case.name);
            }
            Mode::WorkerPanics => {
                let panic_clock: Arc<dyn Elapsed> = Arc::new(PanickingClock);
                let outcome = tokio::time::timeout(
                    ceiling(),
                    shutdown_bounded(None, None, bound, panic_clock, waiter.as_ref()),
                )
                .await
                .expect("panicking shutdown worker did not resolve");
                assert_eq!(outcome, case.want, "{}", case.name);
            }
        }
    }
}
