//! The counts of the events of the data collector, as the metrics pipeline exports them.
#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;

use opentelemetry_sdk::metrics::InMemoryMetricExporter;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ScopeMetrics};
use semaffore_core::events::EventIntake;
use semaffore_otel::{RuntimeMetrics, Settings, Variables};

#[tokio::test(flavor = "multi_thread")]
async fn the_counts_go_out_by_outcome() {
    let exporter = InMemoryMetricExporter::default();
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
    let runtime = tokio::runtime::Handle::current();
    let metrics =
        RuntimeMetrics::with_exporter(&settings, exporter.clone(), None, &runtime).unwrap();
    let events = Arc::new(EventIntake::default());
    metrics.observe_events(Arc::clone(&events));
    events.count(7, 2, 3);
    metrics.meter_provider().force_flush().unwrap();

    let mut got = BTreeMap::new();
    for resource in exporter.get_finished_metrics().unwrap() {
        for metric in resource.scope_metrics().flat_map(ScopeMetrics::metrics) {
            if metric.name() != "semaffore.collector.events" {
                continue;
            }
            let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
                panic!("not a counter");
            };
            for point in sum.data_points() {
                let outcome = point.attributes().map(|a| a.value.to_string()).collect();
                got.insert(outcome, point.value());
            }
        }
    }
    let want: BTreeMap<String, u64> = [
        ("received", 7),
        ("ingested", 0),
        ("invalid", 2),
        ("not_public", 3),
        ("oversized", 0),
    ]
    .map(|(outcome, count)| (outcome.to_owned(), count))
    .into();
    assert_eq!(got, want);
}
