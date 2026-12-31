//! The counter of the segment stores, as the exporter receives it.

use std::sync::Arc;

use opentelemetry_sdk::metrics::InMemoryMetricExporter;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use rstest::rstest;
use semaffore_core::{BoxFuture, Command, Members, Reply, Store, StoreError, Stores};
use semaffore_otel::RuntimeMetrics;

/// A store that has refused this many lookups.
struct Refused(u64);

impl Store for Refused {
    fn refused_while_dialing(&self) -> u64 {
        self.0
    }

    fn round_trip<'a>(
        &'a self,
        _: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async { Err(StoreError::Unavailable) })
    }

    fn members<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<Members>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn version<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Ok(None) })
    }
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn the_lookups_refused_while_dialing_are_exported_as_one_sum() {
    let settings = crate::common::settings();
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &settings,
        exporter.clone(),
        None,
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    let stores: [(&str, Arc<dyn Store>); 2] =
        [("a", Arc::new(Refused(2))), ("b", Arc::new(Refused(3)))];
    metrics.observe_segment_stores(Stores(
        stores
            .into_iter()
            .map(|(name, store)| (name.to_owned(), store))
            .collect(),
    ));
    metrics.meter_provider().force_flush().unwrap();
    let mut points = Vec::new();
    for resource in exporter.get_finished_metrics().unwrap() {
        for metric in resource
            .scope_metrics()
            .flat_map(opentelemetry_sdk::metrics::data::ScopeMetrics::metrics)
            .filter(|metric| metric.name() == "semaffore.segment.refused_while_dialing")
        {
            let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
                panic!("not a u64 sum");
            };
            points = sum
                .data_points()
                .map(|point| (point.attributes().count(), point.value()))
                .collect();
        }
    }
    assert_eq!(points, [(0, 5)]);
}
