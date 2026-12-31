//! Tests for bounded telemetry shutdown and splitting the bound across traces and metrics.
#![cfg(test)]

pub mod common;

use rstest::rstest;
use semaffore_testhelpers::ManualTicker;
use std::net::TcpListener;
use std::sync::{Arc, mpsc};
use std::time::Duration;

use opentelemetry_sdk::metrics::InMemoryMetricExporter;
use opentelemetry_sdk::trace::InMemorySpanExporter;
use semaffore_core::{Component, Elapsed, Tracer};
use semaffore_otel::{
    OtelTracer, RuntimeMetrics, Settings, ShutdownError, ShutdownOutcome, Variables,
    shutdown_bounded, shutdown_pair,
};
use semaffore_testhelpers::{ManualWaiter, test_timeout};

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
    test_timeout()
}

/// What one signal does when it is shut down: the time it takes and what it says.
type Signal = (Duration, Result<(), &'static str>);

fn told(outcome: Result<(), &'static str>) -> Result<(), ShutdownError> {
    outcome.map_err(|msg| ShutdownError::Provider(msg.to_owned()))
}

const BOUND: Duration = Duration::from_millis(1000);

// want: the bound each signal was given, in milliseconds
#[rstest]
#[case::traces_takes_zero_ms_so_metrics_gets_full_bound(
    Some((Duration::ZERO, Ok(()))), true, (Some(1000), Some(1000))
)]
#[case::traces_takes_400_ms_so_metrics_gets_600_ms(
    Some((Duration::from_millis(400), Ok(()))), true, (Some(1000), Some(600))
)]
#[case::traces_exceeds_bound_so_metrics_gets_zero_ms(
    Some((Duration::from_millis(1200), Ok(()))), true, (Some(1000), Some(0))
)]
#[case::traces_fails_after_300_ms_and_metrics_still_runs_with_700_ms(
    Some((Duration::from_millis(300), Err("trace failed"))), true, (Some(1000), Some(700))
)]
#[case::traces_absent_so_metrics_gets_full_bound(None, true, (None, Some(1000)))]
#[case::metrics_absent_so_traces_gets_full_bound(
    Some((Duration::from_millis(200), Ok(()))), false, (Some(1000), None)
)]
#[case::both_absent(None, false, (None, None))]
fn shutdown_pair_splits_bound_with_injected_clock(
    #[case] traces: Option<Signal>,
    #[case] with_metrics: bool,
    #[case] bounds: (Option<u64>, Option<u64>),
) {
    let clock = ManualTicker::default();
    let (mut traces_bound, mut metrics_bound) = (None, None);
    let traces_fn = traces.map(|(spent, outcome)| {
        let (clock, seen) = (&clock, &mut traces_bound);
        move |left| {
            *seen = Some(left);
            clock.advance(spent);
            told(outcome)
        }
    });
    let metrics_fn = with_metrics.then(|| {
        let seen = &mut metrics_bound;
        move |left| {
            *seen = Some(left);
            Ok(())
        }
    });
    let result = shutdown_pair(traces_fn, metrics_fn, BOUND, &clock);
    assert_eq!(
        (traces_bound, metrics_bound),
        (
            bounds.0.map(Duration::from_millis),
            bounds.1.map(Duration::from_millis)
        )
    );
    assert_eq!(
        result,
        (
            traces.map(|(_, outcome)| told(outcome)),
            with_metrics.then_some(Ok(()))
        )
    );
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
        endpoint: Some(endpoint),
        ..common::settings()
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
        "silent collector never received a connection"
    );
    tokio::time::timeout(ceiling(), async {
        while waiter.waits() < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("shutdown_bounded never waited on the injected waiter");
    assert_eq!(waiter.delays(), vec![bound]);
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

#[rstest]
#[case::traces_only_against_silent_collector(false)]
#[case::traces_and_metrics_against_silent_collector(true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_bounded_ends_at_injected_bound_against_silent_collector(
    #[case] with_metrics: bool,
) {
    let clock: Arc<dyn Elapsed> = Arc::new(ManualTicker::default());
    let waiter = Arc::new(ManualWaiter::new());
    let outcome = run_silent_case(with_metrics, NEVER, clock, waiter).await;
    assert_eq!(outcome, ShutdownOutcome::TimedOut);
}

#[rstest]
#[tokio::test]
async fn a_fast_in_memory_exporter_completes_before_the_bound() {
    let cfg = common::settings();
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
    let waiter = ManualWaiter::new();
    let clock: Arc<dyn Elapsed> = Arc::new(ManualTicker::default());
    let outcome = tokio::time::timeout(
        ceiling(),
        shutdown_bounded(Some(tracer), Some(metrics), NEVER, clock, &waiter),
    )
    .await
    .expect("in-memory shutdown did not finish");
    assert_eq!(
        outcome,
        ShutdownOutcome::Completed {
            traces: Some(Ok(())),
            metrics: Some(Ok(())),
        }
    );
}

#[rstest]
#[tokio::test]
async fn a_panicking_shutdown_worker_reports_worker_failed() {
    let waiter = ManualWaiter::new();
    let outcome = tokio::time::timeout(
        ceiling(),
        shutdown_bounded(None, None, NEVER, Arc::new(PanickingClock), &waiter),
    )
    .await
    .expect("panicking shutdown worker did not resolve");
    assert_eq!(outcome, ShutdownOutcome::WorkerFailed);
}
