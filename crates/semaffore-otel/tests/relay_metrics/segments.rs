//! The counts of the segments and their stores, as the exporter receives them.

use std::collections::BTreeMap;
use std::sync::Arc;

use opentelemetry_sdk::metrics::InMemoryMetricExporter;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{
    BoxFuture, Command, FileId, Members, Registry, Reply, SegmentSetup, Segments, SegmentsHandle,
    Status, Store, StoreError, Stores, Trace,
};
use semaffore_otel::RuntimeMetrics;
use semaffore_testhelpers::{FixedClock, SwitchStore, snapshot_of};

/// A store that has refused this many lookups.
pub(crate) struct Refused(pub(crate) u64);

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

/// The segments of a file whose one lookup segment has `over` after its connection.
fn audiences(setup: &SegmentSetup, over: &str) -> Arc<Segments> {
    let body = semaffore_testhelpers::segments_file(&format!(
        "segments:\n  - {{name: s, connection: c, mode: lookup{over}}}\n"
    ));
    let file = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
    let files = [(
        FileId::new("audiences", "beta.yaml", body.as_bytes()),
        Arc::clone(&file),
    )];
    Arc::new(setup.build(&file.segments).checked_by_object(setup, &files))
}

/// Two flag sets hold two contents of one segments file that differ in the breaker of a segment only: they share its
/// cache, and the answers held are counted once.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn a_cache_that_two_breakers_share_is_counted_once() {
    static OFF: Trace = Trace::off();
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &crate::common::settings(),
        exporter.clone(),
        None,
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    let store: Arc<dyn Store> = Arc::new(SwitchStore::answering());
    let setup = SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), store)]),
        ..semaffore_testhelpers::segment_setup()
    };
    let first = audiences(&setup, "");
    first.prefetch_traced(&[("s", "bob")], &OFF).await;
    let second = audiences(&setup, ", breaker: {failures: 1}");
    let sets = [("one", first), ("two", second)].map(|(name, segments)| {
        semaffore_testhelpers::flag_set(
            name.to_owned(),
            vec![ApiKey::from([name, "key"].join("-"))],
            Default::default(),
            "v".to_owned(),
            Arc::default(),
        )
        .with_segments(BTreeMap::new(), Some(SegmentsHandle(segments)))
    });
    let registry = Arc::new(Registry::default());
    registry.store(snapshot_of(sets.into()));
    metrics.observe_relay(
        &registry,
        &Arc::new(Status::new()),
        Arc::new(FixedClock::epoch()),
    );
    metrics.meter_provider().force_flush().unwrap();
    let mut held = Vec::new();
    for resource in exporter.get_finished_metrics().unwrap() {
        for metric in resource
            .scope_metrics()
            .flat_map(opentelemetry_sdk::metrics::data::ScopeMetrics::metrics)
            .filter(|metric| metric.name() == "semaffore.segment.cache.entries")
        {
            let AggregatedMetrics::U64(MetricData::Gauge(gauge)) = metric.data() else {
                panic!("not a u64 gauge");
            };
            held = gauge
                .data_points()
                .map(opentelemetry_sdk::metrics::data::GaugeDataPoint::value)
                .collect();
        }
    }
    assert_eq!(held, [1]);
}
