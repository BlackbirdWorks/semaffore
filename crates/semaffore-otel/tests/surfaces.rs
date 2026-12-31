//! The `RuntimeMetrics` observers of the config checks, the usage ledger, the data collector and the listeners, one
//! table per method.
#![cfg(test)]

pub mod common;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry_sdk::metrics::InMemoryMetricExporter;
use opentelemetry_sdk::metrics::data::{
    AggregatedMetrics, MetricData, ResourceMetrics, ScopeMetrics,
};
use rstest::rstest;
use semaffore_core::{BoxFuture, ConfigCheck as _, Elapsed, Monotonic, RunningChecks, Waiter};
use semaffore_loader::{BoundedCheck, Places};
use semaffore_otel::{CollectorCounts, ListenerCounts, RuntimeMetrics};
use semaffore_testhelpers::wait_until;
use semaffore_usage::UsageLedger;

struct Never;

impl Waiter for Never {
    fn wait(&self, _: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
}

fn exporting() -> (RuntimeMetrics, InMemoryMetricExporter) {
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &common::settings(),
        exporter.clone(),
        None,
        &tokio::runtime::Handle::current(),
    )
    .expect("metrics");
    (metrics, exporter)
}

/// The points of one export whose instrument starts with `prefix`, as `name attribute-values`.
fn points(
    metrics: &RuntimeMetrics,
    exporter: &InMemoryMetricExporter,
    prefix: &str,
) -> BTreeMap<String, u64> {
    exporter.reset();
    metrics.meter_provider().force_flush().expect("flushed");
    let batches = exporter.get_finished_metrics().expect("metrics");
    let mut got = BTreeMap::new();
    let all = batches.iter().flat_map(ResourceMetrics::scope_metrics);
    for metric in all.flat_map(ScopeMetrics::metrics) {
        if !metric.name().starts_with(prefix) {
            continue;
        }
        let AggregatedMetrics::U64(data) = metric.data() else {
            continue;
        };
        let values: Vec<_> = match data {
            MetricData::Sum(sum) => sum
                .data_points()
                .map(|p| (p.attributes().cloned().collect::<Vec<_>>(), p.value()))
                .collect(),
            MetricData::Gauge(gauge) => gauge
                .data_points()
                .map(|p| (p.attributes().cloned().collect::<Vec<_>>(), p.value()))
                .collect(),
            _ => Vec::new(),
        };
        for (attributes, value) in values {
            let attributes: Vec<_> = attributes.iter().map(|kv| kv.value.to_string()).collect();
            got.insert(format!("{} {}", metric.name(), attributes.join(",")), value);
        }
    }
    got
}

fn expected(rows: &[(&str, u64)]) -> BTreeMap<String, u64> {
    rows.iter()
        .map(|(name, value)| ((*name).to_owned(), *value))
        .collect()
}

#[rstest]
#[case::one_check_runs(1)]
#[case::three_checks_run(3)]
#[tokio::test(flavor = "multi_thread")]
async fn observe_config_checks(#[case] asks: usize) {
    let (metrics, exporter) = exporting();
    let waiter: Arc<dyn Waiter> = Arc::new(Never);
    let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
    let second = Duration::from_secs(1);
    let places = Arc::new(Places::new(1, second, &clock, &waiter));
    places
        .map()
        .replace(std::iter::once(("a".to_owned(), 0)).collect());
    let check = Arc::new(BoundedCheck::new(
        places,
        second,
        (Arc::clone(&waiter), waiter),
        clock,
        Duration::ZERO,
    ));
    metrics.observe_config_checks(Arc::<BoundedCheck>::clone(&check));
    // calls of one slot may share one check, so each call has its own slot of the one flag set
    let calls: Vec<_> = (0..asks)
        .map(|n| {
            let check = Arc::clone(&check);
            tokio::spawn(async move {
                let name = "a".to_owned();
                check
                    .check_now(&n.to_string(), std::slice::from_ref(&name))
                    .await
            })
        })
        .collect();
    let every = Duration::from_millis(1);
    assert!(wait_until(every, async || check.running() == asks).await);
    let want = u64::try_from(asks).expect("count");
    assert_eq!(
        points(&metrics, &exporter, "semaffore.configsync."),
        expected(&[("semaffore.configsync.checks.running ", want)])
    );
    calls.iter().for_each(tokio::task::JoinHandle::abort);
}

/// A second implementation of the port: a fixed count.
struct Fixed(usize);

impl RunningChecks for Fixed {
    fn running(&self) -> usize {
        self.0
    }
}

#[rstest]
#[case::none(0)]
#[case::some(7)]
#[tokio::test(flavor = "multi_thread")]
async fn observe_config_checks_of_the_port(#[case] running: usize) {
    let (metrics, exporter) = exporting();
    metrics.observe_config_checks(Arc::new(Fixed(running)));
    let want = u64::try_from(running).expect("count");
    assert_eq!(
        points(&metrics, &exporter, "semaffore.configsync."),
        expected(&[("semaffore.configsync.checks.running ", want)])
    );
}

#[rstest]
#[case::one_set_of_two_flags(vec![vec!["first", "second"]], 0, [2, 1, 1])]
#[case::two_sets(vec![vec!["first", "second", "third"], vec!["fourth"]], 0, [4, 2, 2])]
// the counters of the flags stay until a drain, the set that nobody holds is released by the next one
#[case::a_set_let_go_before_the_next(vec![vec!["first", "second"], vec!["third"]], 1, [3, 1, 2])]
#[tokio::test(flavor = "multi_thread")]
async fn observe_usage_ledger(
    #[case] sets: Vec<Vec<&'static str>>,
    #[case] let_go: usize,
    #[case] want: [u64; 3],
) {
    let (metrics, exporter) = exporting();
    let ledger = Arc::new(UsageLedger::new());
    metrics.observe_usage_ledger(&ledger);
    let held: Vec<_> = sets
        .iter()
        .enumerate()
        .filter_map(|(n, flags)| {
            let counters = ledger.retain(&n.to_string(), flags.iter().copied());
            (n >= let_go).then_some(counters)
        })
        .collect();
    let [flags, loaded, registrations] = want;
    assert_eq!(
        points(&metrics, &exporter, "semaffore.usage.ledger."),
        expected(&[
            ("semaffore.usage.ledger.flags ", flags),
            ("semaffore.usage.ledger.sets ", loaded),
            ("semaffore.usage.ledger.registrations ", registrations),
        ])
    );
    drop(held);
}

#[rstest]
#[case::few([1, 2, 3, 4, 5])]
#[case::more([60, 70, 80, 90, 100])]
#[tokio::test(flavor = "multi_thread")]
async fn observe_collector(#[case] counts: [u64; 5]) {
    let (metrics, exporter) = exporting();
    let [refused, waited, free_bytes, shares, share_writes] = counts;
    metrics.observe_collector(move || CollectorCounts {
        refused,
        waited,
        free_bytes,
        shares,
        share_writes,
    });
    assert_eq!(
        points(&metrics, &exporter, "semaffore.collector."),
        expected(&[
            ("semaffore.collector.refused ", refused),
            ("semaffore.collector.waited ", waited),
            ("semaffore.collector.budget.free ", free_bytes),
            ("semaffore.collector.budget.shares ", shares),
            ("semaffore.collector.budget.share_writes ", share_writes),
        ])
    );
}

fn api_with_tls() -> Vec<ListenerCounts> {
    vec![ListenerCounts {
        listener: "api",
        no_delay: 7,
        handshake_failures: Some(3),
    }]
}

fn both_without_and_with_tls() -> Vec<ListenerCounts> {
    vec![
        ListenerCounts {
            listener: "api",
            no_delay: 2,
            handshake_failures: None,
        },
        ListenerCounts {
            listener: "ops",
            no_delay: 1,
            handshake_failures: Some(9),
        },
    ]
}

#[rstest]
#[case::one_listener_with_tls(
    api_with_tls,
    &[
        ("semaffore.http.server.connections.no_delay api", 7),
        ("semaffore.http.server.tls.handshake_failures api", 3),
    ]
)]
#[case::a_listener_without_tls_has_no_handshake_series(
    both_without_and_with_tls,
    &[
        ("semaffore.http.server.connections.no_delay api", 2),
        ("semaffore.http.server.connections.no_delay ops", 1),
        ("semaffore.http.server.tls.handshake_failures ops", 9),
    ]
)]
#[tokio::test(flavor = "multi_thread")]
async fn observe_listeners(
    #[case] read: fn() -> Vec<ListenerCounts>,
    #[case] want: &[(&str, u64)],
) {
    let (metrics, exporter) = exporting();
    metrics.observe_listeners(Arc::new(read));
    assert_eq!(
        points(&metrics, &exporter, "semaffore.http.server."),
        expected(want)
    );
}
