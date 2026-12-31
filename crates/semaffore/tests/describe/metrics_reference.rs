//! `docs/userguide/relay-proxy/metrics.md` is held against what the relay exports: every instrument is started through the
//! public API of `semaffore-otel`, given something to report, and read back from an in-memory exporter.

use semaffore_testhelpers::snapshot_of;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::KeyValue;
use opentelemetry_sdk::metrics::InMemoryMetricExporter;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ScopeMetrics};
use opentelemetry_sdk::trace::InMemorySpanExporter;
use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};
use rstest::rstest;
use semaffore_core::{
    BoxFuture, CallBound, Command, ConnStates, Elapsed, EventIntake, FlagSetState, Limit,
    LineDrops, LoadReport, Members, Monotonic, Registry, Reply, RequestLimit, SegmentSetup,
    SegmentsHandle, ServerStart, SourceReport, SpanEnd, Status, Store, StoreError, Stores,
    TimedCall, TimerWaiter, Trace, Tracer as _, Waiter,
};
use semaffore_eval::RuleFailure;
use semaffore_loader::{BoundedCheck, Places};
use semaffore_otel::{
    CollectorCounts, ListenerCounts, OtelTracer, RuntimeMetrics, S3Counts, Settings, StreamCounts,
    TransportCounts, Variables, WebSocketCounts,
};
use semaffore_stream::limiter::{Caps, Limiter, random_jitter};
use semaffore_testhelpers::{FixedClock, ManualTicker, MemoryStore, MemoryUsageSink, SwitchStore};
use semaffore_usage::{FlushSettings, Flusher, UsageLedger};

/// The attributes whose values are a closed set, so the page names each one that shows up here.
const CLOSED: &[&str] = &[
    "network.protocol.name",
    "outcome",
    "process.cpu.state",
    "reason",
    "semaphore.exporter.kind",
    "semaphore.flagsource.result",
    "semaphore.listener",
    "semaphore.s3.operation",
    "semaphore.segment.breaker.state",
    "semaphore.segment.command",
    "semaphore.segment.kind",
    "semaphore.segment.lookup.outcome",
    "semaphore.segment.reason",
    "transport",
    "url.scheme",
];

/// The kind and the unit of each metric.
type Metrics = BTreeMap<String, (String, String)>;

/// What a row of a metric must name: the attribute keys, and the values of the closed ones.
type Words = BTreeSet<(String, String)>;

fn words<'a>(found: &mut Words, name: &str, attributes: impl Iterator<Item = &'a KeyValue>) {
    for label in attributes {
        let key = label.key.as_str();
        found.insert((name.to_owned(), key.to_owned()));
        if CLOSED.contains(&key) {
            found.insert((name.to_owned(), label.value.to_string()));
        }
    }
}

fn read<T: Copy>(found: &mut Words, name: &str, data: &MetricData<T>) -> &'static str {
    match data {
        MetricData::Gauge(gauge) => {
            for point in gauge.data_points() {
                words(found, name, point.attributes());
            }
            "gauge"
        }
        MetricData::Sum(sum) => {
            for point in sum.data_points() {
                words(found, name, point.attributes());
            }
            if sum.is_monotonic() {
                "counter"
            } else {
                "up-down counter"
            }
        }
        MetricData::Histogram(histogram) => {
            for point in histogram.data_points() {
                words(found, name, point.attributes());
            }
            "histogram"
        }
        MetricData::ExponentialHistogram(_) => "exponential histogram",
    }
}

fn settings() -> Settings {
    Settings {
        endpoint: None,
        service_name: None,
        sampler: None,
        skip_paths: Vec::new(),
        trusted_caller: false,
        version: "test".to_owned(),
        ca_pem: None,
        variables: Variables::default(),
    }
}

/// A flag set with a lookup segment on each of two connections; `one` fails until its breaker opens, and the only call
/// that `slow` may have out is held, so that the next one is refused.
async fn segments(metrics: &RuntimeMetrics, registry: &Arc<Registry>) -> Arc<dyn Store> {
    let (failing, slow) = (
        Arc::new(MemoryStore::new()),
        Arc::new(SwitchStore::silent()),
    );
    let states = ConnStates::default();
    let one: Arc<dyn Store> = Arc::<MemoryStore>::clone(&failing);
    let other: Arc<dyn Store> = Arc::<SwitchStore>::clone(&slow);
    let setup = SegmentSetup {
        states: states.clone(),
        call: CallBound::default().with_concurrency(NonZeroUsize::new(1)),
        stores: BTreeMap::from([("one".to_owned(), one), ("slow".to_owned(), other)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    metrics.observe_lookups(&states);
    let body = semaffore_testhelpers::segments_file(
        "segments:\n  - {name: a, connection: one, mode: lookup}\n  - {name: b, connection: slow, mode: lookup}\n",
    );
    let doc = semaffore_testhelpers::segments_document(&body).unwrap();
    let segments = Arc::new(setup.build(&doc.segments));
    let flag_set = FlagSetState::shared(
        "main".to_owned(),
        Vec::new(),
        (Arc::default(), Arc::default()),
        String::new(),
        registry.rule_failure_log(),
    )
    .with_segments(BTreeMap::new(), Some(SegmentsHandle(Arc::clone(&segments))));
    registry.store(snapshot_of(vec![flag_set]));
    let off = Trace::off();
    failing.set_down(true);
    for id in ["c", "d", "e", "f", "g", "h"] {
        segments.prefetch_traced(&[("a", id)], &off).await;
    }
    let mut held = std::pin::pin!(segments.prefetch_traced(&[("b", "c")], &off));
    // the next call is refused only while this one is out: wait until the store has it
    tokio::select! {
        _ = &mut held => {}
        () = slow.began(1) => {}
    }
    segments.prefetch_traced(&[("b", "d")], &off).await;
    failing
}

/// One source that passed, one exporter, one failed rule and one dropped log line.
fn relay(metrics: &RuntimeMetrics, registry: &Arc<Registry>) {
    let status = Arc::new(Status::new());
    let flusher = Arc::new(Flusher::new(
        "usage",
        Arc::new(UsageLedger::new()),
        Arc::new(MemoryUsageSink::new()),
        FlushSettings::default(),
    ));
    status.set_adapters(Stores(BTreeMap::new()), vec![flusher]);
    status.set_request_limits(vec![RequestLimit {
        connection: "bucket".to_owned(),
        max_per_second: 1,
        limit: Arc::new(Limit::new(1, Arc::new(Monotonic::start()))),
    }]);
    status.set_line_drops(LineDrops::new(Arc::new(|| 1)));
    status.publish_report(LoadReport {
        sources: vec![SourceReport {
            source: "files/flags/".to_owned(),
            passes: 1,
            failures: 1,
            last_pass: Some(jiff::Timestamp::UNIX_EPOCH),
            ..SourceReport::default()
        }],
        ..LoadReport::default()
    });
    let failure = [RuleFailure {
        rule_index: 0,
        limit: false,
    }];
    registry.rule_failure_log().note("main", "banner", &failure);
    metrics.observe_relay(registry, &status, Arc::new(FixedClock::epoch()));
}

fn streams(metrics: &RuntimeMetrics) {
    let clock = Arc::new(Monotonic::start());
    metrics.observe_streams(&Arc::new(Limiter::new(
        Caps::default(),
        clock,
        random_jitter(),
    )));
    metrics.observe_stream_clients(Arc::new(|| StreamCounts {
        transports: vec![TransportCounts {
            transport: "sse",
            ..TransportCounts::default()
        }],
        start_write_errors: Some(0),
        websocket: Some(WebSocketCounts::default()),
    }));
}

/// The checks that clients ask for, the usage ledger, the data collector and the listeners.
fn surfaces(metrics: &RuntimeMetrics) {
    let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter);
    let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
    let places = Arc::new(Places::new(1, Duration::ZERO, &clock, &waiter));
    let second = Duration::from_secs(1);
    let check = BoundedCheck::new(places, second, (Arc::clone(&waiter), waiter), clock, second);
    metrics.observe_config_checks(Arc::new(check));
    metrics.observe_usage_ledger(&Arc::new(UsageLedger::new()));
    metrics.observe_collector(CollectorCounts::default);
    metrics.observe_listeners(Arc::new(|| {
        vec![ListenerCounts {
            listener: "api",
            no_delay: 1,
            handshake_failures: Some(1),
        }]
    }));
}

/// A request served and a call to each store.
fn calls(metrics: &RuntimeMetrics) {
    let tracer = OtelTracer::with_simple_exporter(&settings(), InMemorySpanExporter::default())
        .with_meter_provider(&metrics.meter_provider());
    let mut span = tracer.server(&ServerStart {
        method: "POST",
        route: Some("/ofrep/v1/evaluate/flags"),
        path: "/ofrep/v1/evaluate/flags",
        host: "relay.local",
        peer: None,
        client: None,
        user_agent: None,
        http_version: "1.1",
        tls: false,
        headers: &(),
    });
    span.finish(SpanEnd {
        status: Some(200),
        ..SpanEnd::default()
    });
    let timer = metrics.call_timer();
    let took = Duration::from_millis(1);
    let http = TimedCall::Http {
        method: "GET",
        status: Some(200),
        scheme: "https",
        host: "store.example",
        port: Some(443),
    };
    timer.ran(&http, took);
    timer.ran(&TimedCall::Command { failed: true }, took);
}

/// Every instrument of the relay, as the exporter receives it.
async fn exported() -> (Metrics, Words) {
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &settings(),
        exporter.clone(),
        None,
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    let registry = Arc::new(Registry::default());
    let store = segments(&metrics, &registry).await;
    relay(&metrics, &registry);
    streams(&metrics);
    surfaces(&metrics);
    calls(&metrics);
    metrics.observe_events(Arc::new(EventIntake::default()));
    metrics.observe_s3(Arc::new(|| {
        vec![S3Counts {
            connection: "store".to_owned(),
            ..S3Counts::default()
        }]
    }));
    let transacting: Arc<dyn Store> = Arc::new(Transacting);
    metrics.observe_segment_stores(Stores(BTreeMap::from([
        ("one".to_owned(), store),
        ("two".to_owned(), transacting),
    ])));
    metrics.meter_provider().force_flush().unwrap();
    let (mut found, mut named) = (Metrics::new(), Words::new());
    for batch in exporter.get_finished_metrics().unwrap() {
        for metric in batch.scope_metrics().flat_map(ScopeMetrics::metrics) {
            let name = metric.name();
            let kind = match metric.data() {
                AggregatedMetrics::F64(data) => read(&mut named, name, data),
                AggregatedMetrics::I64(data) => read(&mut named, name, data),
                AggregatedMetrics::U64(data) => read(&mut named, name, data),
            };
            found.insert(name.to_owned(), (kind.to_owned(), metric.unit().to_owned()));
        }
    }
    (found, named)
}

/// Adds one row of a metrics table to what the page documents.
#[track_caller]
fn document_row(row: &[(String, Vec<String>)], found: &mut Metrics, named: &mut Words) {
    let [name, kind, unit, attributes, ..] = row else {
        panic!("a short row: {row:?}");
    };
    let name = name.0.clone();
    for word in &attributes.1 {
        named.insert((name.clone(), word.clone()));
    }
    let value = (kind.0.clone(), unit.0.clone());
    assert_eq!(found.insert(name, value), None, "a metric has two rows");
}

/// The tables of the page whose first heading is `Metric`: the kind and unit of each row, and the code spans of its
/// attributes cell.
fn documented(document: &str) -> (Metrics, Words) {
    let (mut found, mut named) = (Metrics::new(), Words::new());
    let (mut head, mut wanted) = (false, false);
    let mut row: Vec<(String, Vec<String>)> = Vec::new();
    for event in Parser::new_ext(document, Options::ENABLE_TABLES) {
        match event {
            Event::Start(Tag::TableHead) => {
                head = true;
                row.clear();
            }
            Event::Start(Tag::TableRow) => row.clear(),
            Event::Start(Tag::TableCell) => row.push((String::new(), Vec::new())),
            Event::End(TagEnd::TableHead) => {
                head = false;
                wanted = row.first().is_some_and(|cell| cell.0 == "Metric");
            }
            Event::End(TagEnd::TableRow) if wanted && !head => {
                document_row(&row, &mut found, &mut named);
            }
            Event::End(TagEnd::Table) => wanted = false,
            Event::Text(text) => {
                if let Some(cell) = row.last_mut() {
                    cell.0.push_str(&text);
                }
            }
            Event::Code(code) => {
                if let Some(cell) = row.last_mut() {
                    cell.0.push_str(&code);
                    cell.1.push(code.to_string());
                }
            }
            _ => {}
        }
    }
    (found, named)
}

/// A store whose lookups run in a transaction: only such a store has a `semaffore.segment.transaction.enabled` series.
struct Transacting;

impl Store for Transacting {
    fn transaction_enabled(&self) -> Option<bool> {
        Some(true)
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

const METRICS_PAGE: &str = include_str!("../../../../docs/userguide/relay-proxy/metrics.md");

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn the_metrics_page_names_every_exported_metric_and_no_other() {
    let (page, page_words) = documented(METRICS_PAGE);
    let (relay, relay_words) = exported().await;
    assert_eq!(page, relay, "(the page, the relay)");
    let missing: Vec<_> = relay_words.difference(&page_words).collect();
    assert_eq!(
        missing,
        Vec::<&(String, String)>::new(),
        "attributes and values that the page lacks"
    );
}
