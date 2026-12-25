//! The metrics of the change streams.

use std::collections::BTreeMap;
use std::sync::Arc;

use opentelemetry_sdk::metrics::InMemoryMetricExporter;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ScopeMetrics};
use semaffore_core::ratelimit::Monotonic;
use semaffore_otel::{
    RuntimeMetrics, Settings, StreamCounts, TransportCounts, Variables, WebSocketCounts,
};
use semaffore_stream::limiter::{Caller, Caps, Limiter, Transport, random_jitter};

fn labels<'a>(attributes: impl Iterator<Item = &'a opentelemetry::KeyValue>) -> String {
    let mut labels: Vec<String> = attributes.map(|label| label.value.to_string()).collect();
    labels.sort();
    labels.join(",")
}

#[tokio::test(flavor = "multi_thread")]
async fn the_counts_of_the_streams_are_exported() {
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
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &settings,
        exporter.clone(),
        None,
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    let caps = Caps {
        max: Some(2),
        anonymous: Some(1),
        ..Caps::default()
    };
    let limiter = Arc::new(Limiter::new(
        caps,
        Arc::new(Monotonic::start()),
        random_jitter(),
    ));
    metrics.observe_streams(&limiter);
    metrics.observe_stream_clients(Arc::new(|| StreamCounts {
        transports: vec![TransportCounts {
            transport: "websocket",
            registered: 3,
            stale: 4,
        }],
        start_write_errors: Some(5),
        websocket: Some(WebSocketCounts {
            writes: 6,
            flag_sets: 7,
            queue_full: 8,
            write_timeouts: 9,
            write_errors: 10,
        }),
    }));
    let anonymous = limiter.acquire(Transport::Sse, Caller::Anonymous);
    let share = limiter.acquire(Transport::WebSocket, Caller::Anonymous);
    let second = limiter.acquire(Transport::Sse, Caller::Unscoped);
    let over = limiter.acquire(Transport::Sse, Caller::Unscoped);
    assert_eq!(
        [&anonymous, &share, &second, &over].map(Result::is_ok),
        [true, false, true, false]
    );
    metrics.meter_provider().force_flush().unwrap();

    let mut found = BTreeMap::new();
    for batch in exporter.get_finished_metrics().unwrap() {
        for metric in batch.scope_metrics().flat_map(ScopeMetrics::metrics) {
            let points: Vec<(String, u64)> = match metric.data() {
                AggregatedMetrics::U64(MetricData::Gauge(gauge)) => gauge
                    .data_points()
                    .map(|point| (labels(point.attributes()), point.value()))
                    .collect(),
                AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
                    .data_points()
                    .map(|point| (labels(point.attributes()), point.value()))
                    .collect(),
                _ => continue,
            };
            for (labels, value) in points {
                found.insert(format!("{} {labels}", metric.name()), value);
            }
        }
    }
    found.retain(|name, _| name.starts_with("semaphore.streams."));
    let want = [
        ("semaphore.streams.max ", 2),
        ("semaphore.streams.open sse", 2),
        ("semaphore.streams.open websocket", 0),
        ("semaphore.streams.refused anonymous_cap,sse", 0),
        ("semaphore.streams.refused anonymous_cap,websocket", 1),
        ("semaphore.streams.refused cap,sse", 1),
        ("semaphore.streams.refused cap,websocket", 0),
        ("semaphore.streams.refused draining,sse", 0),
        ("semaphore.streams.refused draining,websocket", 0),
        ("semaphore.streams.refused key_cap,sse", 0),
        ("semaphore.streams.refused key_cap,websocket", 0),
        ("semaphore.streams.registered websocket", 3),
        ("semaphore.streams.stale_events websocket", 4),
        ("semaphore.streams.start_write_errors ", 5),
        ("semaphore.streams.websocket.closed queue_full", 8),
        ("semaphore.streams.websocket.closed write_error", 10),
        ("semaphore.streams.websocket.closed write_timeout", 9),
        ("semaphore.streams.websocket.flagsets ", 7),
        ("semaphore.streams.websocket.writes ", 6),
    ];
    let want: BTreeMap<String, u64> = want
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value))
        .collect();
    assert_eq!(found, want);
}
