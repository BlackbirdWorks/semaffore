//! The state of the relay as metrics, read through the in-memory exporter.

use rstest::rstest;
use semaffore_testhelpers::FixedClock;
use semaffore_testhelpers::Steps;
use semaffore_testhelpers::snapshot_of;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use opentelemetry_sdk::metrics::InMemoryMetricExporter;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ScopeMetrics};
use semaffore_config::{Layout, MissingKey, SegmentOnError};
use semaffore_core::{
    BoxFuture, CallBound, ConnStates, Due, FlagSetState, FlushSettings, Flusher, LineDrops,
    LoadReport, Loader, LoaderConfig, LookupSpec, MAX_FLAG_SERIES, MetaRead, Normalize, Object,
    ObjectInfo, PassLines, Registry, SegmentSetup, Segments, SegmentsHandle, SetReport, SetSource,
    Source, SourceError, SourceReport, Status, Store, Stores, TimedCall, Trace, UsageError,
    UsageLedger, Version,
};
use semaffore_eval::RuleFailure;
use semaffore_otel::{RuntimeMetrics, S3Counts};
use semaffore_testhelpers::{ManualTicker, ManualWaiter, MemoryStore, MemoryUsageSink};

const EPOCH: FixedClock = FixedClock::epoch();

fn labels<'a>(attributes: impl Iterator<Item = &'a opentelemetry::KeyValue>) -> String {
    let mut labels: Vec<String> = attributes.map(|label| label.value.to_string()).collect();
    labels.sort();
    labels.join(",")
}

fn exported(metrics: &RuntimeMetrics, exporter: &InMemoryMetricExporter) -> BTreeMap<String, u64> {
    exporter.reset();
    assert!(metrics.meter_provider().force_flush().is_ok());
    let mut found = BTreeMap::new();
    for batch in exporter.get_finished_metrics().unwrap_or_default() {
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
                AggregatedMetrics::F64(MetricData::Gauge(gauge)) => gauge
                    .data_points()
                    // the ages of this test are whole seconds
                    .map(|point| {
                        let text = format!("{}={}", labels(point.attributes()), point.value());
                        (text, 0)
                    })
                    .collect(),
                AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
                    .data_points()
                    .map(|point| (labels(point.attributes()), point.count()))
                    .collect(),
                _ => continue,
            };
            for (labels, value) in points {
                found.insert(format!("{} {labels}", metric.name()), value);
            }
        }
    }
    found.retain(|name, _| name.starts_with("semaffore."));
    found
}

/// The attribute names of each metric of the last export, as `metric key,key`.
fn names(exporter: &InMemoryMetricExporter) -> BTreeSet<String> {
    let joined = |attributes: &mut dyn Iterator<Item = &opentelemetry::KeyValue>| {
        let mut keys: Vec<&str> = attributes.map(|label| label.key.as_str()).collect();
        keys.sort_unstable();
        keys.join(",")
    };
    let mut found = BTreeSet::new();
    for batch in exporter.get_finished_metrics().unwrap_or_default() {
        for metric in batch.scope_metrics().flat_map(ScopeMetrics::metrics) {
            let keys: Vec<String> = match metric.data() {
                AggregatedMetrics::U64(MetricData::Gauge(gauge)) => gauge
                    .data_points()
                    .map(|point| joined(&mut point.attributes()))
                    .collect(),
                AggregatedMetrics::U64(MetricData::Sum(sum)) => sum
                    .data_points()
                    .map(|point| joined(&mut point.attributes()))
                    .collect(),
                AggregatedMetrics::F64(MetricData::Gauge(gauge)) => gauge
                    .data_points()
                    .map(|point| joined(&mut point.attributes()))
                    .collect(),
                AggregatedMetrics::F64(MetricData::Histogram(histogram)) => histogram
                    .data_points()
                    .map(|point| joined(&mut point.attributes()))
                    .collect(),
                _ => continue,
            };
            let name = metric.name();
            let of_relay = keys.iter().map(|keys| format!("{name} {keys}"));
            found.extend(of_relay.filter(|text| text.starts_with("semaffore.")));
        }
    }
    found
}

fn want(rows: &[(&str, u64)]) -> BTreeMap<String, u64> {
    rows.iter()
        .map(|(name, value)| ((*name).to_owned(), *value))
        .collect()
}

/// Two exporters of one ledger: the store of the first refuses one write as read-only.
fn two_flushers(ledger: &Arc<UsageLedger>) -> [Arc<Flusher>; 2] {
    let sink = Arc::new(MemoryUsageSink::new());
    sink.script([Err(UsageError::ReadOnly)]);
    let flusher = Arc::new(Flusher::new(
        "usage",
        Arc::clone(ledger),
        sink,
        // room for one owed record: the second one of the failed flush is dropped by the bound
        FlushSettings {
            max_queued: Some(1),
            ..FlushSettings::default()
        },
    ));
    // a second exporter of the same ledger, whose store takes everything: each counts for itself
    let second = Arc::new(flusher.another(
        "other",
        Arc::new(MemoryUsageSink::new()),
        FlushSettings::default(),
    ));
    [flusher, second]
}

const LOADER: [&str; 6] = [
    "documents.parsed",
    "entry_lists.held",
    "flag_merges",
    "queries.parsed",
    "segment_providers.held",
    "set_files.held",
];

/// `rows` and the series of the two exporters: dropped, flush failures, lost, queued and sent of each.
fn with_usage(rows: &[(&str, u64)], usage: [[u64; 5]; 2]) -> BTreeMap<String, u64> {
    let mut all = want(rows);
    let names = ["dropped", "flush_failures", "lost", "queued", "sent"];
    for (exporter, values) in ["usage", "other"].into_iter().zip(usage) {
        for (name, value) in names.into_iter().zip(values) {
            all.insert(format!("semaffore.usage.{name} {exporter},valkey"), value);
        }
    }
    // no lane has passed
    for name in LOADER {
        all.insert(format!("semaffore.loader.{name} "), 0);
    }
    all
}

/// One place that passed 90 s before the clock of the export, and one that never did.
fn two_places() -> LoadReport {
    LoadReport {
        sources: vec![
            SourceReport {
                source: "control/flagsets/".to_owned(),
                passes: 3,
                failures: 2,
                last_pass: Some(Timestamp::from_second(-90).unwrap()),
                ..SourceReport::default()
            },
            SourceReport {
                source: "$bootstrap/".to_owned(),
                failures: 1,
                ..SourceReport::default()
            },
        ],
        ..LoadReport::default()
    }
}

#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn the_state_of_the_relay_is_exported() {
    let settings = crate::common::settings();
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &settings,
        exporter.clone(),
        None,
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    let ledger = Arc::new(UsageLedger::new());
    let [flusher, second] = two_flushers(&ledger);
    let registry = Arc::new(Registry::default());
    let status = Arc::new(Status::new());
    status.set_adapters(
        Stores(BTreeMap::new()),
        vec![Arc::clone(&flusher), Arc::clone(&second)],
    );
    status.set_line_drops(LineDrops::new(Arc::new(|| 7)));
    metrics.observe_relay(&registry, &status, Arc::new(EPOCH));

    // before the first pass there is no age
    let start = [
        ("semaffore.log.lines.dropped ", 7),
        ("semaffore.flagsets.refused ", 0),
        ("semaffore.flagsets.served ", 0),
        ("semaffore.reloads.rejected ", 0),
    ];
    let start = with_usage(&start, [[0, 0, 0, 0, 0], [0, 0, 0, 0, 0]]);
    assert_eq!(exported(&metrics, &exporter), start);

    let mut report = two_places();
    report.place.invalid_count = 4;
    report.sets = vec![SetReport {
        name: "main".to_owned(),
        flags: 1,
        rejected: 0,
        api_keys: 1,
        segments: None,
    }];
    status.publish_report(report);
    status.count_rejected_reload(Timestamp::UNIX_EPOCH);
    let counted = ledger.retain("main", ["banner", "other"].into_iter());
    counted.count("banner", 1);
    counted.count("other", 1);
    flusher.flush(&ManualWaiter::new()).await;
    second.flush(&ManualWaiter::new()).await;
    let failure = [RuleFailure {
        rule_index: 0,
        limit: false,
    }];
    let log = registry.rule_failure_log();
    log.note("main", "banner", &failure);
    log.note("main", "banner", &failure);

    let after = [
        ("semaffore.log.lines.dropped ", 7),
        ("semaffore.flagsets.refused ", 4),
        ("semaffore.flagsets.served ", 1),
        ("semaffore.flagsource.last_pass.age control/flagsets/=90", 0),
        ("semaffore.flagsource.passes $bootstrap/,failed", 1),
        ("semaffore.flagsource.passes control/flagsets/,failed", 2),
        ("semaffore.flagsource.passes $bootstrap/,ok", 0),
        ("semaffore.flagsource.passes control/flagsets/,ok", 3),
        ("semaffore.reloads.rejected ", 1),
        ("semaffore.rules.failures banner,main", 2),
    ];
    let after = with_usage(&after, [[1, 1, 0, 1, 0], [0, 0, 0, 0, 2]]);
    assert_eq!(exported(&metrics, &exporter), after);
    let named = [
        "semaffore.flagsets.refused ",
        "semaffore.flagsets.served ",
        "semaffore.flagsource.last_pass.age semaphore.flagsource.source",
        "semaffore.flagsource.passes semaphore.flagsource.result,semaphore.flagsource.source",
        "semaffore.log.lines.dropped ",
        "semaffore.reloads.rejected ",
        "semaffore.rules.failures semaphore.flag.name,semaphore.flagset.name",
        "semaffore.usage.dropped semaphore.exporter.kind,semaphore.exporter.name",
        "semaffore.usage.flush_failures semaphore.exporter.kind,semaphore.exporter.name",
        "semaffore.usage.lost semaphore.exporter.kind,semaphore.exporter.name",
        "semaffore.usage.queued semaphore.exporter.kind,semaphore.exporter.name",
        "semaffore.usage.sent semaphore.exporter.kind,semaphore.exporter.name",
    ];
    let loader = LOADER.map(|name| format!("semaffore.loader.{name} "));
    let named: BTreeSet<String> = named.map(str::to_owned).into_iter().chain(loader).collect();
    assert_eq!(names(&exporter), named);

    // at the cap: the flags over it share one series
    for flag in 0..=MAX_FLAG_SERIES {
        log.note("main", &format!("f{flag}"), &failure);
    }
    let found = exported(&metrics, &exporter);
    let rules: Vec<(&String, &u64)> = found
        .iter()
        .filter(|(name, _)| name.starts_with("semaffore.rules.failures"))
        .collect();
    assert_eq!(rules.len(), MAX_FLAG_SERIES.saturating_add(1), "{rules:?}");
    assert_eq!(found["semaffore.rules.failures true"], 2);
}

/// The durations of the calls to the stores, under the names of the client libraries of semaphore.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn the_calls_to_the_stores_are_timed() {
    let settings = crate::common::settings();
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &settings,
        exporter.clone(),
        None,
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    let timer = metrics.call_timer();
    let took = Duration::from_millis(3);
    let http = |status| TimedCall::Http {
        method: "GET",
        status,
        scheme: "https",
        host: "store.example",
        port: None,
    };
    timer.ran(&http(Some(200)), took);
    timer.ran(&http(None), took);
    timer.ran(&TimedCall::Command { failed: false }, took);
    timer.ran(&TimedCall::Command { failed: true }, took);
    metrics.meter_provider().force_flush().unwrap();
    let mut got = BTreeMap::new();
    for batch in exporter.get_finished_metrics().unwrap() {
        for metric in batch.scope_metrics().flat_map(ScopeMetrics::metrics) {
            match metric.data() {
                AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
                    for point in histogram.data_points() {
                        let key = format!("{}|{}", metric.name(), labels(point.attributes()));
                        got.insert(key, point.count());
                    }
                }
                AggregatedMetrics::U64(MetricData::Sum(sum))
                    if metric.name() == "valkey_command_errors" =>
                {
                    for point in sum.data_points() {
                        got.insert(metric.name().to_owned(), point.value());
                    }
                }
                _ => {}
            }
        }
    }
    let want = want(&[
        (
            "http.client.request.duration|200,GET,https,store.example",
            1,
        ),
        ("http.client.request.duration|GET,https,store.example", 1),
        ("valkey_command_duration_seconds|", 2),
        ("valkey_command_errors", 1),
    ]);
    assert_eq!(got, want);
}

/// The segment counts are by connection, and a segment that two flag sets hold is counted once.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn the_segment_counts_are_exported_by_connection() {
    let settings = crate::common::settings();
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &settings,
        exporter.clone(),
        None,
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    let store = Arc::new(MemoryStore::new());
    store.put_set("key-of-held", &["alice"]);
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("main-valkey", Arc::<MemoryStore>::clone(&store));
    segments.add_lookup(
        "held",
        LookupSpec {
            connection: "main-valkey".to_owned(),
            layout: Layout::Set,
            key: "key-of-held".to_owned(),
            missing: MissingKey::NotMember,
            on_error: SegmentOnError::NotMember,
            normalize: Normalize::None,
            ttl: Duration::from_secs(30),
            negative_ttl: Duration::from_secs(5),
            max_entries: 10,
            shards: 1,
            hold: false,
            meta_key: None,
            version_key: None,
            interval: Duration::from_secs(5),
        },
    );
    let segments = Arc::new(segments);
    let registry = Arc::new(Registry::default());
    let flag_sets = ["one", "two"].map(|name| {
        FlagSetState::shared(
            name.to_owned(),
            Vec::new(),
            (Arc::default(), Arc::default()),
            String::new(),
            registry.rule_failure_log(),
        )
        .with_segments(BTreeMap::new(), Some(SegmentsHandle(Arc::clone(&segments))))
    });
    registry.store(snapshot_of(flag_sets.into()));
    metrics.observe_relay(&registry, &Arc::new(Status::new()), Arc::new(EPOCH));
    let of_segments = || {
        let mut found = exported(&metrics, &exporter);
        found.retain(|name, _| name.starts_with("semaffore.segment."));
        found
    };
    let rows = |lookups, hits, errors, closed, open| {
        want(&[
            ("semaffore.segment.lookups main-valkey", lookups),
            ("semaffore.segment.cache_hits main-valkey", hits),
            ("semaffore.segment.store_errors main-valkey", errors),
            ("semaffore.segment.breakers closed,main-valkey", closed),
            ("semaffore.segment.breakers half_open,main-valkey", 0),
            ("semaffore.segment.breakers main-valkey,open", open),
            ("semaffore.segment.unsupported_format main-valkey", 0),
        ])
    };

    assert_eq!(of_segments(), rows(0, 0, 0, 1, 0));
    let named = [
        "semaffore.segment.breakers semaphore.segment.breaker.state,semaphore.segment.connection",
        "semaffore.segment.cache_hits semaphore.segment.connection",
        "semaffore.segment.lookups semaphore.segment.connection",
        "semaffore.segment.store_errors semaphore.segment.connection",
        "semaffore.segment.unsupported_format semaphore.segment.connection",
    ];
    let mut found = names(&exporter);
    found.retain(|name| name.starts_with("semaffore.segment."));
    assert_eq!(found, named.map(str::to_owned).into());
    for _ in 0..3 {
        segments
            .prefetch_traced(&[("held", "alice")], &Trace::off())
            .await;
    }
    assert_eq!(of_segments(), rows(3, 2, 0, 1, 0));
    store.set_down(true);
    for id in ["b", "c", "d", "e", "f"] {
        segments
            .prefetch_traced(&[("held", id)], &Trace::off())
            .await;
    }
    let mut after = rows(8, 2, 5, 0, 1);
    after.extend(want(&[
        ("semaffore.segment.breaker.transitions main-valkey,open", 1),
        ("semaffore.segment.unknown main-valkey,store", 5),
    ]));
    assert_eq!(of_segments(), after);
}

/// The lookups refused by the cap on the calls of their connection, an addition over semaphore.
// one worker: the held call cannot end between the two asks
#[rstest]
#[tokio::test]
async fn the_lookups_refused_by_the_concurrency_limit_are_counted() {
    let Rig {
        metrics,
        exporter,
        store,
        segments,
        ..
    } = rig_with(CallBound::default().with_concurrency(NonZeroUsize::new(1)));
    let refused = || {
        let mut found = exported(&metrics, &exporter);
        found.retain(|name, _| name.starts_with("semaffore.segment.concurrency."));
        found
    };
    assert_eq!(refused(), want(&[]), "before any refusal");
    store.set_slow(true);
    let off = Trace::off();
    let mut held = std::pin::pin!(segments.prefetch_traced(&[("look", "a")], &off));
    tokio::select! {
        biased;
        _ = &mut held => {}
        () = std::future::ready(()) => {}
    }
    segments.prefetch_traced(&[("look", "b")], &off).await;
    let want_one = [("semaffore.segment.concurrency.refused v", 1)];
    assert_eq!(refused(), want(&want_one));
}

/// semaphore `semaphore_segment_unsupported_format`: the segments of each connection whose metadata format is not read,
/// each name once.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn the_segments_in_an_unsupported_format_are_counted_by_connection() {
    let settings = crate::common::settings();
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &settings,
        exporter.clone(),
        None,
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    let store = Arc::new(MemoryStore::new());
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default(),
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
    };
    let body = semaffore_testhelpers::segments_file(
        "segments:\n  - {name: snap, connection: v, mode: snapshot}\n  - {name: look, connection: v, mode: lookup}\n",
    );
    let doc = semaffore_testhelpers::segments_document(&body).unwrap();
    let segments = Arc::new(setup.build(&doc.segments));
    let registry = Arc::new(Registry::default());
    let flag_sets = ["one", "two"].map(|name| {
        FlagSetState::shared(
            name.to_owned(),
            Vec::new(),
            (Arc::default(), Arc::default()),
            String::new(),
            registry.rule_failure_log(),
        )
        .with_segments(BTreeMap::new(), Some(SegmentsHandle(Arc::clone(&segments))))
    });
    registry.store(snapshot_of(flag_sets.into()));
    metrics.observe_relay(&registry, &Arc::new(Status::new()), Arc::new(EPOCH));
    for (round, meta, count) in [
        (
            "both unsupported",
            Some(MetaRead::Unsupported(Some(2), false)),
            2,
        ),
        ("read again", None, 0),
    ] {
        for name in ["snap", "look"] {
            let key = semaffore_core::meta_key("", name);
            match &meta {
                Some(meta) => store.put_meta(&key, meta.clone()),
                None => store.remove_meta(&key),
            }
        }
        let mut lines = PassLines::default();
        segments
            .watch_pass_lines("v", Due::ALL, None, &mut lines)
            .await;
        let got = exported(&metrics, &exporter)
            .get("semaffore.segment.unsupported_format v")
            .copied();
        assert_eq!(got, Some(count), "{round}");
    }
}

/// A lookup segment `look` of a memory store, observed by the instruments.
struct Rig {
    metrics: RuntimeMetrics,
    exporter: InMemoryMetricExporter,
    store: Arc<MemoryStore>,
    clock: Arc<ManualTicker>,
    segments: Arc<Segments>,
}

fn rig() -> Rig {
    rig_with(CallBound::default())
}

#[cfg(test)]
fn rig_with(call: CallBound) -> Rig {
    let settings = crate::common::settings();
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &settings,
        exporter.clone(),
        None,
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    let store = Arc::new(MemoryStore::new());
    store.put_set("k", &["a"]);
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let clock = Arc::new(ManualTicker::default());
    let states = ConnStates::default();
    let setup = SegmentSetup {
        states: states.clone(),
        call,
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
    };
    metrics.observe_lookups(&states);
    let body = semaffore_testhelpers::segments_file(
        "segments:\n  - {name: look, connection: v, mode: lookup}\n  - {name: gone, connection: v, mode: lookup, missingKey: unknown}\n  - {name: snap, connection: v, mode: snapshot}\n",
    );
    let doc = semaffore_testhelpers::segments_document(&body).unwrap();
    let segments = Arc::new(setup.build(&doc.segments));
    let registry = Arc::new(Registry::default());
    let flag_set = FlagSetState::shared(
        "one".to_owned(),
        Vec::new(),
        (Arc::default(), Arc::default()),
        String::new(),
        registry.rule_failure_log(),
    )
    .with_segments(BTreeMap::new(), Some(SegmentsHandle(Arc::clone(&segments))));
    registry.store(snapshot_of(vec![flag_set]));
    metrics.observe_relay(&registry, &Arc::new(Status::new()), Arc::new(EPOCH));
    Rig {
        metrics,
        exporter,
        store,
        clock,
        segments,
    }
}

/// semaphore `semaphore_segment_lookup_duration_seconds`, `semaphore_segment_unknown_total` and
/// `semaphore_segment_breaker_transitions_total`: each series is absent until its first event, and an answer from
/// memory is not timed.
#[rstest]
#[tokio::test(flavor = "multi_thread")]
async fn the_events_of_the_lookups_are_counted_and_timed() {
    let Rig {
        metrics,
        exporter,
        store,
        clock,
        segments,
    } = rig();
    let ask = |id: &'static str| {
        let segments = Arc::clone(&segments);
        async move {
            segments
                .prefetch_traced(&[("look", id)], &Trace::off())
                .await;
        }
    };
    let events = || {
        let mut found = exported(&metrics, &exporter);
        found.retain(|name, _| {
            [
                "semaffore.segment.lookup.duration ",
                "semaffore.segment.unknown ",
                "semaffore.segment.breaker.transitions ",
            ]
            .iter()
            .any(|metric| name.starts_with(metric))
        });
        found
    };
    let mut rows: BTreeMap<String, u64> = BTreeMap::new();
    let mut expect = |changed: &[(&str, u64)]| {
        rows.extend(want(changed));
        rows.clone()
    };

    assert_eq!(events(), expect(&[]), "before any lookup");
    ask("a").await;
    ask("a").await;
    let ok = "semaffore.segment.lookup.duration ok,v";
    assert_eq!(events(), expect(&[(ok, 1)]), "one call, one hit");
    // semaphore counts neither as unknown: a set that is missing under missingKey unknown, and a snapshot segment that
    // was never loaded
    segments
        .prefetch_traced(&[("gone", "a"), ("snap", "a")], &Trace::off())
        .await;
    assert_eq!(events(), expect(&[(ok, 2)]), "missing and never loaded");
    store.set_slow(true);
    ask("b").await;
    let want_timeout = [
        ("semaffore.segment.lookup.duration timeout,v", 1),
        ("semaffore.segment.unknown timeout,v", 1),
    ];
    assert_eq!(events(), expect(&want_timeout), "a slow store");
    store.set_slow(false);
    store.set_down(true);
    for id in ["c", "d", "e", "f"] {
        ask(id).await;
    }
    let want_open = [
        ("semaffore.segment.lookup.duration error,v", 4),
        ("semaffore.segment.unknown store,v", 4),
        ("semaffore.segment.breaker.transitions open,v", 1),
    ];
    assert_eq!(events(), expect(&want_open), "the fifth failure opens");
    ask("g").await;
    let refused = [("semaffore.segment.unknown circuit_open,v", 1)];
    assert_eq!(events(), expect(&refused), "no call while open");
    store.set_down(false);
    clock.advance(Duration::from_secs(10));
    ask("h").await;
    let closed = [
        (ok, 3),
        ("semaffore.segment.breaker.transitions half_open,v", 1),
        ("semaffore.segment.breaker.transitions closed,v", 1),
    ];
    assert_eq!(events(), expect(&closed), "the probe closes");
    let key = semaffore_core::meta_key("", "look");
    store.put_meta(&key, MetaRead::Unsupported(Some(2), false));
    let mut lines = PassLines::default();
    segments
        .watch_pass_lines("v", Due::ALL, None, &mut lines)
        .await;
    ask("i").await;
    let unsupported = [("semaffore.segment.unknown unsupported_format,v", 1)];
    assert_eq!(events(), expect(&unsupported), "a format not read");
    assert_event_names(&exporter);
}

fn assert_event_names(exporter: &InMemoryMetricExporter) {
    let mut found = names(exporter);
    found.retain(|name| {
        name.contains(".lookup.duration ")
            || name.contains(".unknown ")
            || name.contains(".transitions ")
    });
    let named = [
        "semaffore.segment.breaker.transitions semaphore.segment.breaker.state,semaphore.segment.connection",
        "semaffore.segment.lookup.duration semaphore.segment.connection,semaphore.segment.lookup.outcome",
        "semaffore.segment.unknown semaphore.segment.connection,semaphore.segment.reason",
    ];
    assert_eq!(found, named.map(str::to_owned).into());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_requests_and_waits_of_each_s3_connection_are_exported() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &crate::common::settings(),
        exporter.clone(),
        None,
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    metrics.observe_s3(Arc::new(|| {
        vec![S3Counts {
            connection: "store".to_owned(),
            lists: 1,
            gets: 2,
            heads: 3,
            retries: 4,
            holds: 5,
        }]
    }));

    let want = [
        ("semaffore.s3.holds store", 5),
        ("semaffore.s3.operations get,store", 2),
        ("semaffore.s3.operations head,store", 3),
        ("semaffore.s3.operations list,store", 1),
        ("semaffore.s3.retries store", 4),
    ];
    let want = want.map(|(name, value)| (name.to_owned(), value));
    assert_eq!(exported(&metrics, &exporter), want.into());
    let named = [
        "semaffore.s3.holds semaphore.flagsource.connection",
        "semaffore.s3.operations semaphore.flagsource.connection,semaphore.s3.operation",
        "semaffore.s3.retries semaphore.flagsource.connection",
    ];
    assert_eq!(names(&exporter), named.map(str::to_owned).into());
}

/// A flag set file and the flag file it names.
struct TwoFiles;

const TWO_FILES: [(&str, &str); 2] = [
    (
        "f.yaml",
        "f:\n  variations: {on: true}\n  defaultRule: {variation: on}\n",
    ),
    (
        "sets/a.yaml",
        "name: a\npublic: true\nflags:\n  - key: f.yaml\n",
    ),
];

impl Source for TwoFiles {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        let found = TWO_FILES
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, body)| ObjectInfo {
                key: (*key).to_owned(),
                version: Version::new(*body),
                size: None,
                modified: None,
            })
            .collect();
        Box::pin(async { Ok(found) })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        let found = TWO_FILES
            .iter()
            .find(|(named, _)| *named == key)
            .map(|(_, body)| Object {
                key: key.to_owned(),
                version: Version::new(*body),
                body: body.as_bytes().to_vec(),
                modified: None,
            })
            .ok_or(SourceError::NotFound);
        Box::pin(async { found })
    }
}

/// The counts of the lanes reach the export once a pass is kept.
#[tokio::test(flavor = "multi_thread")]
async fn the_work_of_the_loader_is_exported() {
    let exporter = InMemoryMetricExporter::default();
    let metrics = RuntimeMetrics::with_exporter(
        &crate::common::settings(),
        exporter.clone(),
        None,
        &tokio::runtime::Handle::current(),
    )
    .unwrap();
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "mem".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let (registry, status) = (Arc::new(Registry::default()), Arc::new(Status::new()));
    let shared: Arc<dyn Source> = Arc::new(TwoFiles);
    let sources = BTreeMap::from([("mem".to_owned(), shared)]);
    let loader = Loader::new(config, sources, Arc::clone(&registry), Arc::clone(&status));
    metrics.observe_relay(&registry, &status, Arc::new(EPOCH));
    let loader_series = |found: BTreeMap<String, u64>| -> Vec<(String, u64)> {
        found
            .into_iter()
            .filter(|(name, _)| name.starts_with("semaffore.loader."))
            .collect()
    };
    let want = |values: [u64; 6]| -> Vec<(String, u64)> {
        LOADER
            .iter()
            .zip(values)
            .map(|(name, value)| (format!("semaffore.loader.{name} "), value))
            .collect()
    };
    assert_eq!(loader_series(exported(&metrics, &exporter)), want([0; 6]));

    Steps::new(loader).pass().await;

    assert_eq!(
        loader_series(exported(&metrics, &exporter)),
        want([2, 1, 1, 0, 0, 1])
    );
}
