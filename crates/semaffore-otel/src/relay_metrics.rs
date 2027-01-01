//! The state of the relay as metrics. Every value is read from a counter the relay already keeps, when the metrics are
//! exported: the request path does nothing for them. Attributes hold names of the configuration only.
//!
//! semaphore has these facts in its Prometheus metrics and `/info`; here they go out over OTLP.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::metrics::{Histogram, Meter, MeterProvider as _};
use opentelemetry::{KeyValue, StringValue};
use semaffore_core::{
    ConnStates, ConnectionCounts, LoaderStats, LookupOutcome, LookupTimer, Registry, Status,
    connection_counts,
};
use semaffore_eval::Clock;

use crate::RuntimeMetrics;

const FLAG_SET: &str = "semaphore.flagset.name";
pub(crate) const CONNECTION: &str = "semaphore.segment.connection";
const SOURCE: &str = "semaphore.flagsource.source";

/// The buckets of the lookup duration, in seconds: semaphore `resolver.DurationBounds`.
const LOOKUP_BOUNDARIES: &[f64] = &[
    0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0,
];

impl RuntimeMetrics {
    /// Time the store calls of the lookups of these connections (`semaffore.segment.lookup.duration`) and export the
    /// member lists written since the start (`semaffore.segment.inline.lists`).
    ///
    /// ```
    /// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    /// use semaffore_core::ConnStates;
    /// use semaffore_otel::{RuntimeMetrics, Settings, Variables};
    ///
    /// # let settings = Settings {
    /// #     endpoint: None, service_name: None, sampler: None, skip_paths: Vec::new(),
    /// #     trusted_caller: false, version: "test".to_owned(), ca_pem: None, variables: Variables::default(),
    /// # };
    /// # let runtime = tokio::runtime::Runtime::new().unwrap();
    /// let metrics = RuntimeMetrics::with_exporter(
    ///     &settings,
    ///     InMemoryMetricExporter::default(),
    ///     None,
    ///     runtime.handle(),
    /// )
    /// .unwrap();
    /// metrics.observe_lookups(&ConnStates::default());
    /// ```
    pub fn observe_lookups(&self, states: &ConnStates) {
        let meter = self.meter_provider().meter("semaffore.relay");
        crate::store_metrics::member_lists(&meter, states);
        let histogram = meter
            .f64_histogram("semaffore.segment.lookup.duration")
            .with_unit("s")
            .with_description("Duration of the store calls of segment lookups")
            .with_boundaries(LOOKUP_BOUNDARIES.to_vec())
            .build();
        states.time_lookups(Arc::new(LookupDuration(histogram)));
    }

    /// Export the flag source passes, the flag sets served and refused, the rejected reloads, the failed rules, the
    /// queue of the usage exporter, the segment counts of each connection and the dropped log lines.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    /// use semaffore_core::{Registry, Status};
    /// use semaffore_otel::{RuntimeMetrics, Settings, Variables};
    ///
    /// # struct Now;
    /// # impl semaffore_eval::Clock for Now {
    /// #     fn now(&self) -> jiff::Timestamp { jiff::Timestamp::UNIX_EPOCH }
    /// # }
    /// # let settings = Settings {
    /// #     endpoint: None, service_name: None, sampler: None, skip_paths: Vec::new(),
    /// #     trusted_caller: false, version: "test".to_owned(), ca_pem: None, variables: Variables::default(),
    /// # };
    /// # let runtime = tokio::runtime::Runtime::new().unwrap();
    /// let metrics = RuntimeMetrics::with_exporter(
    ///     &settings,
    ///     InMemoryMetricExporter::default(),
    ///     None,
    ///     runtime.handle(),
    /// )
    /// .unwrap();
    /// metrics.observe_relay(
    ///     &Arc::new(Registry::default()),
    ///     &Arc::new(Status::new()),
    ///     Arc::new(Now),
    /// );
    /// ```
    pub fn observe_relay(
        &self,
        registry: &Arc<Registry>,
        status: &Arc<Status>,
        clock: Arc<dyn Clock + Send + Sync>,
    ) {
        let meter = self.meter_provider().meter("semaffore.relay");
        passes(&meter, status, clock);
        flag_sets(&meter, status);
        rules(&meter, registry);
        usage(&meter, status);
        segments(&meter, registry);
        crate::store_metrics::segments(&meter, registry);
        crate::store_metrics::usage(&meter, status);
        crate::relay_counts::flag_sources(&meter, status);
        log_lines(&meter, status);
        loader(&meter, status);
    }

    /// Export the operations, retries and waits of each S3 connection as `read` counts them at each export.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    /// use semaffore_otel::{RuntimeMetrics, S3Counts, Settings, Variables};
    ///
    /// # let settings = Settings {
    /// #     endpoint: None, service_name: None, sampler: None, skip_paths: Vec::new(),
    /// #     trusted_caller: false, version: "test".to_owned(), ca_pem: None, variables: Variables::default(),
    /// # };
    /// # let runtime = tokio::runtime::Runtime::new().unwrap();
    /// let metrics = RuntimeMetrics::with_exporter(
    ///     &settings,
    ///     InMemoryMetricExporter::default(),
    ///     None,
    ///     runtime.handle(),
    /// )
    /// .unwrap();
    /// metrics.observe_s3(Arc::new(Vec::<S3Counts>::new));
    /// ```
    pub fn observe_s3(&self, read: Arc<dyn Fn() -> Vec<S3Counts> + Send + Sync>) {
        let meter = self.meter_provider().meter("semaffore.relay");
        s3_failures(&meter, &read);
        s3_operations(&meter, read);
    }
}

/// The requests of one S3 connection, counted since the start.
///
/// ```
/// use semaffore_otel::S3Counts;
///
/// let counts = S3Counts {
///     connection: "flags".to_owned(),
///     lists: 1,
///     ..S3Counts::default()
/// };
/// assert_eq!(counts.gets, 0);
/// ```
#[derive(Debug, Clone, Default)]
pub struct S3Counts {
    /// The name of the connection in the configuration.
    pub connection: String,
    /// `ListObjectsV2` operations, one for each page.
    pub lists: u64,
    /// `GetObject` operations.
    pub gets: u64,
    /// `HeadObject` operations.
    pub heads: u64,
    /// Requests sent again after a transient failure.
    pub retries: u64,
    /// Throttling answers whose `Retry-After` made the relay wait.
    pub holds: u64,
}

type ReadS3 = Arc<dyn Fn() -> Vec<S3Counts> + Send + Sync>;

const SOURCE_CONNECTION: &str = "semaphore.flagsource.connection";

fn s3_operations(meter: &Meter, read: ReadS3) {
    meter
        .u64_observable_counter("semaffore.s3.operations")
        .with_unit("{operation}")
        .with_description("Operations sent to S3, by connection and operation")
        .with_callback(move |observer| {
            for counts in read() {
                for (operation, count) in [
                    ("list", counts.lists),
                    ("get", counts.gets),
                    ("head", counts.heads),
                ] {
                    observer.observe(
                        count,
                        &[
                            KeyValue::new(SOURCE_CONNECTION, counts.connection.clone()),
                            KeyValue::new("semaphore.s3.operation", operation),
                        ],
                    );
                }
            }
        })
        .build();
}

fn s3_failures(meter: &Meter, read: &ReadS3) {
    let counters: [(&str, &str, &str, S3Count); 2] = [
        (
            "semaffore.s3.retries",
            "{request}",
            "Requests to S3 sent again after a transient failure",
            |counts| counts.retries,
        ),
        (
            "semaffore.s3.holds",
            "{answer}",
            "Throttling answers of S3 that made the relay wait",
            |counts| counts.holds,
        ),
    ];
    for (name, unit, description, count) in counters {
        let read = Arc::clone(read);
        meter
            .u64_observable_counter(name)
            .with_unit(unit)
            .with_description(description)
            .with_callback(move |observer| {
                for counts in read() {
                    let attributes = [KeyValue::new(SOURCE_CONNECTION, counts.connection.clone())];
                    observer.observe(count(&counts), &attributes);
                }
            })
            .build();
    }
}

type S3Count = fn(&S3Counts) -> u64;

type Loaded = fn(&LoaderStats) -> usize;

/// The work and the holdings of the loader, over all flag sources.
fn loader(meter: &Meter, status: &Arc<Status>) {
    let counters: [(&str, &str, &str, Loaded); 3] = [
        (
            "semaffore.loader.documents.parsed",
            "{document}",
            "Parses of fetched documents",
            |stats| stats.documents_parsed,
        ),
        (
            "semaffore.loader.queries.parsed",
            "{query}",
            "Distinct query texts of each flag file parsed, added up; a failing one for each rule",
            |stats| stats.queries_parsed,
        ),
        (
            "semaffore.loader.flag_merges",
            "{merge}",
            "Merges of the flag files of a flag set",
            |stats| stats.flag_merges,
        ),
    ];
    for (name, unit, description, count) in counters {
        let read = Arc::clone(status);
        meter
            .u64_observable_counter(name)
            .with_unit(unit)
            .with_description(description)
            .with_callback(move |observer| {
                observer.observe(wide(count(&read.loader_totals())), &[]);
            })
            .build();
    }
    let gauges: [(&str, &str, &str, Loaded); 3] = [
        (
            "semaffore.loader.set_files.held",
            "{file}",
            "Flag set files held",
            |stats| stats.set_files_held,
        ),
        (
            "semaffore.loader.segment_providers.held",
            "{flagset}",
            "Flag sets whose segment provider is held",
            |stats| stats.segment_providers_held,
        ),
        (
            "semaffore.loader.entry_lists.held",
            "{listing}",
            "Listings of flag file entries held to stand in while a listing fails",
            |stats| stats.entry_lists_held,
        ),
    ];
    for (name, unit, description, count) in gauges {
        let read = Arc::clone(status);
        meter
            .u64_observable_gauge(name)
            .with_unit(unit)
            .with_description(description)
            .with_callback(move |observer| {
                observer.observe(wide(count(&read.loader_totals())), &[]);
            })
            .build();
    }
}

/// The clients of the change streams at one moment.
#[derive(Debug, Clone, Default)]
pub struct StreamCounts {
    /// One entry for each transport that is served.
    pub transports: Vec<TransportCounts>,
    /// The SSE streams that ended before their first frames were written; none without SSE.
    pub start_write_errors: Option<u64>,
    /// None without the WebSocket stream.
    pub websocket: Option<WebSocketCounts>,
}

/// The clients of one transport.
#[derive(Debug, Clone, Default)]
pub struct TransportCounts {
    /// `sse` or `websocket`.
    pub transport: &'static str,
    /// The clients that a change published now reaches.
    pub registered: u64,
    /// The changes that a client did not get because it had a newer state.
    pub stale: u64,
}

/// What the WebSocket clients took, and why the relay closed some.
#[derive(Debug, Clone, Copy, Default)]
pub struct WebSocketCounts {
    /// The change messages that clients took.
    pub writes: u64,
    /// The flag sets that have clients.
    pub flag_sets: u64,
    /// Clients closed with a full queue.
    pub queue_full: u64,
    /// Clients closed because a write did not end in time.
    pub write_timeouts: u64,
    /// Clients closed because a write failed.
    pub write_errors: u64,
}

type ReadStreams = Arc<dyn Fn() -> StreamCounts + Send + Sync>;

impl RuntimeMetrics {
    /// Export the clients of the change streams as `read` counts them at each export (semaphore `semaphore_streams_*`,
    /// next to [`Self::observe_streams`]). The only attributes are the transport and the reason, both closed sets.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    /// use semaffore_otel::{RuntimeMetrics, Settings, StreamCounts, Variables};
    ///
    /// # let settings = Settings {
    /// #     endpoint: None, service_name: None, sampler: None, skip_paths: Vec::new(),
    /// #     trusted_caller: false, version: "test".to_owned(), ca_pem: None, variables: Variables::default(),
    /// # };
    /// # let runtime = tokio::runtime::Runtime::new().unwrap();
    /// let metrics = RuntimeMetrics::with_exporter(
    ///     &settings,
    ///     InMemoryMetricExporter::default(),
    ///     None,
    ///     runtime.handle(),
    /// )
    /// .unwrap();
    /// metrics.observe_stream_clients(Arc::new(StreamCounts::default));
    /// ```
    pub fn observe_stream_clients(&self, read: Arc<dyn Fn() -> StreamCounts + Send + Sync>) {
        let meter = self.meter_provider().meter("semaffore.streams");
        transports(&meter, &read);
        websocket(&meter, &read);
        meter
            .u64_observable_counter("semaphore.streams.start_write_errors")
            .with_unit("{stream}")
            .with_description("SSE streams that ended before their first frame was written")
            .with_callback(move |observer| {
                if let Some(count) = read().start_write_errors {
                    observer.observe(count, &[]);
                }
            })
            .build();
    }
}

const TRANSPORT: &str = "transport";
const REASON: &str = "reason";

fn transports(meter: &Meter, read: &ReadStreams) {
    let own = Arc::clone(read);
    meter
        .u64_observable_gauge("semaphore.streams.registered")
        .with_unit("{stream}")
        .with_description("Change streams that a change published now reaches, by transport")
        .with_callback(move |observer| {
            for counts in own().transports {
                let attributes = [KeyValue::new(TRANSPORT, counts.transport)];
                observer.observe(counts.registered, &attributes);
            }
        })
        .build();
    let read = Arc::clone(read);
    meter
        .u64_observable_counter("semaphore.streams.stale_events")
        .with_unit("{event}")
        .with_description("Change events not written to a client that had a newer state")
        .with_callback(move |observer| {
            for counts in read().transports {
                let attributes = [KeyValue::new(TRANSPORT, counts.transport)];
                observer.observe(counts.stale, &attributes);
            }
        })
        .build();
}

fn websocket(meter: &Meter, read: &ReadStreams) {
    let own = Arc::clone(read);
    meter
        .u64_observable_counter("semaphore.streams.websocket.writes")
        .with_unit("{message}")
        .with_description("Change messages that WebSocket clients took")
        .with_callback(move |observer| {
            if let Some(counts) = own().websocket {
                observer.observe(counts.writes, &[]);
            }
        })
        .build();
    let own = Arc::clone(read);
    meter
        .u64_observable_gauge("semaphore.streams.websocket.flagsets")
        .with_unit("{flagset}")
        .with_description("Flag sets that have WebSocket clients")
        .with_callback(move |observer| {
            if let Some(counts) = own().websocket {
                observer.observe(counts.flag_sets, &[]);
            }
        })
        .build();
    let read = Arc::clone(read);
    meter
        .u64_observable_counter("semaphore.streams.websocket.closed")
        .with_unit("{client}")
        .with_description("WebSocket clients that the relay closed, by reason")
        .with_callback(move |observer| {
            if let Some(counts) = read().websocket {
                for (reason, count) in [
                    ("queue_full", counts.queue_full),
                    ("write_timeout", counts.write_timeouts),
                    ("write_error", counts.write_errors),
                ] {
                    observer.observe(count, &[KeyValue::new(REASON, reason)]);
                }
            }
        })
        .build();
}

/// The places are those of the configuration, so the series are two counters and one gauge for each of them, the
/// `flags` block included.
fn passes(meter: &Meter, status: &Arc<Status>, clock: Arc<dyn Clock + Send + Sync>) {
    let read = Arc::clone(status);
    meter
        .u64_observable_counter("semaffore.flagsource.passes")
        .with_unit("{pass}")
        .with_description(
            "Passes over each flag source, by whether they read everything of that source",
        )
        .with_callback(move |observer| {
            for source in &read.report().sources {
                for (result, count) in [("ok", source.passes), ("failed", source.failures)] {
                    observer.observe(
                        count,
                        &[
                            KeyValue::new("semaphore.flagsource.result", result),
                            KeyValue::new(SOURCE, source.source.clone()),
                        ],
                    );
                }
            }
        })
        .build();
    let read = Arc::clone(status);
    meter
        .f64_observable_gauge("semaffore.flagsource.last_pass.age")
        .with_unit("s")
        .with_description(
            "Time since the last pass of each source that read all of it; absent before the first",
        )
        .with_callback(move |observer| {
            for source in &read.report().sources {
                if let Some(last) = source.last_pass {
                    let age = clock.now().duration_since(last).as_secs_f64();
                    observer.observe(
                        age.max(0.0),
                        &[KeyValue::new(SOURCE, source.source.clone())],
                    );
                }
            }
        })
        .build();
}

fn log_lines(meter: &Meter, status: &Arc<Status>) {
    let read = Arc::clone(status);
    meter
        .u64_observable_counter("semaffore.log.lines.dropped")
        .with_unit("{line}")
        .with_description("Log lines dropped because the queue of the log writer was full")
        .with_callback(move |observer| {
            if let Some(dropped) = read.dropped_log_lines() {
                observer.observe(dropped, &[]);
            }
        })
        .build();
}

fn flag_sets(meter: &Meter, status: &Arc<Status>) {
    let read = Arc::clone(status);
    meter
        .u64_observable_gauge("semaffore.flagsets.served")
        .with_unit("{flagset}")
        .with_description("Flag sets that are served")
        .with_callback(move |observer| observer.observe(wide(read.report().sets.len()), &[]))
        .build();
    let read = Arc::clone(status);
    meter
        .u64_observable_gauge("semaffore.flagsets.refused")
        .with_unit("{file}")
        .with_description("Flag set files that are not usable")
        .with_callback(move |observer| {
            observer.observe(wide(read.report().place.invalid_count), &[]);
        })
        .build();
    let read = Arc::clone(status);
    meter
        .u64_observable_counter("semaffore.reloads.rejected")
        .with_unit("{reload}")
        .with_description("Reloads of the bootstrap file that were rejected")
        .with_callback(move |observer| observer.observe(read.rejected_reloads().count, &[]))
        .build();
}

fn rules(meter: &Meter, registry: &Arc<Registry>) {
    let log = registry.rule_failure_log();
    meter
        .u64_observable_counter("semaffore.rules.failures")
        .with_unit("{failure}")
        .with_description("Rule evaluations that failed, by flag set and flag")
        .with_callback(move |observer| {
            let failures = log.by_flag();
            for (set, flag, count) in failures.flags {
                observer.observe(
                    count,
                    &[
                        KeyValue::new(FLAG_SET, set),
                        KeyValue::new("semaphore.flag.name", flag),
                    ],
                );
            }
            if failures.other > 0 {
                // the overflow series of the OpenTelemetry specification
                observer.observe(
                    failures.other,
                    &[KeyValue::new("otel.metric.overflow", true)],
                );
            }
        })
        .build();
}

fn usage(meter: &Meter, status: &Arc<Status>) {
    let attributes = |name: String, kind: &'static str| {
        [
            KeyValue::new("semaphore.exporter.name", name),
            KeyValue::new("semaphore.exporter.kind", kind),
        ]
    };
    let read = Arc::clone(status);
    meter
        .u64_observable_gauge("semaffore.usage.queued")
        .with_unit("{record}")
        .with_description("Usage records taken for the exporter and not written yet")
        .with_callback(move |observer| {
            for state in read.exporters().iter().map(|one| one.state()) {
                observer.observe(state.queued, &attributes(state.name, state.kind));
            }
        })
        .build();
    let read = Arc::clone(status);
    meter
        .u64_observable_counter("semaffore.usage.sent")
        .with_unit("{use}")
        .with_description("Uses the store took")
        .with_callback(move |observer| {
            for flusher in read.exporters() {
                let state = flusher.state();
                let sent = u64::try_from(flusher.counts().written).unwrap_or(0);
                observer.observe(sent, &attributes(state.name, state.kind));
            }
        })
        .build();
    let read = Arc::clone(status);
    meter
        .u64_observable_counter("semaffore.usage.lost")
        .with_unit("{use}")
        .with_description("Uses the store refused for good, or that were sent and never confirmed")
        .with_callback(move |observer| {
            for state in read.exporters().iter().map(|one| one.state()) {
                let lost = u64::try_from(state.usage_lost).unwrap_or(0);
                observer.observe(lost, &attributes(state.name, state.kind));
            }
        })
        .build();
    let read = Arc::clone(status);
    meter
        .u64_observable_counter("semaffore.usage.dropped")
        .with_unit("{use}")
        .with_description(
            "Uses given up for any reason: lost, over the queue bound or out of retries",
        )
        .with_callback(move |observer| {
            for state in read.exporters().iter().map(|one| one.state()) {
                let dropped = u64::try_from(state.usage_dropped).unwrap_or(0);
                observer.observe(dropped, &attributes(state.name, state.kind));
            }
        })
        .build();
    let read = Arc::clone(status);
    meter
        .u64_observable_counter("semaffore.usage.flush_failures")
        .with_unit("{flush}")
        .with_description("Failed flushes of the exporter")
        .with_callback(move |observer| {
            for state in read.exporters().iter().map(|one| one.state()) {
                observer.observe(state.flush_failures, &attributes(state.name, state.kind));
            }
        })
        .build();
}

/// The segment counts by connection, read from the flag sets that are served. No request waits for it.
pub(crate) fn segment_counts(registry: &Registry) -> BTreeMap<String, ConnectionCounts> {
    let snapshot = registry.load();
    connection_counts(
        snapshot
            .sets()
            .filter_map(|set| set.segments.as_ref())
            .map(|handle| &handle.0),
    )
}

type Count = fn(&ConnectionCounts) -> u64;

fn segments(meter: &Meter, registry: &Arc<Registry>) {
    let counters: [(&str, &str, &str, Count); 3] = [
        (
            "semaffore.segment.lookups",
            "{lookup}",
            "Ids looked up in lookup segments",
            |counts| counts.lookups,
        ),
        (
            "semaffore.segment.cache_hits",
            "{lookup}",
            "Lookups answered from the memory of the relay",
            |counts| counts.cache_hits,
        ),
        (
            "semaffore.segment.store_errors",
            "{error}",
            "Failed lookup calls and snapshot pulls",
            |counts| counts.store_errors,
        ),
    ];
    for (name, unit, description, count) in counters {
        let read = Arc::clone(registry);
        meter
            .u64_observable_counter(name)
            .with_unit(unit)
            .with_description(description)
            .with_callback(move |observer| {
                for (connection, counts) in segment_counts(&read) {
                    observer.observe(count(&counts), &[KeyValue::new(CONNECTION, connection)]);
                }
            })
            .build();
    }
    events(meter, registry);
    refusals(meter, registry);
    // semaphore `semaphore_segment_unsupported_format`
    let read = Arc::clone(registry);
    meter
        .u64_observable_gauge("semaffore.segment.unsupported_format")
        .with_unit("{segment}")
        .with_description("Segments whose metadata format the relay does not support")
        .with_callback(move |observer| {
            for (connection, counts) in segment_counts(&read) {
                observer.observe(
                    counts.unsupported_format,
                    &[KeyValue::new(CONNECTION, connection)],
                );
            }
        })
        .build();
    let read = Arc::clone(registry);
    meter
        .u64_observable_gauge("semaffore.segment.breakers")
        .with_unit("{segment}")
        .with_description("Lookup segments by the state of their circuit breaker")
        .with_callback(move |observer| {
            for (connection, counts) in segment_counts(&read) {
                for (state, count) in [
                    ("closed", counts.closed),
                    ("open", counts.open),
                    ("half_open", counts.half_open),
                ] {
                    observer.observe(
                        count,
                        &[
                            KeyValue::new(CONNECTION, connection.clone()),
                            KeyValue::new("semaphore.segment.breaker.state", state),
                        ],
                    );
                }
            }
        })
        .build();
}

/// The counters with a second attribute; a series shows from its first event on.
fn events(meter: &Meter, registry: &Arc<Registry>) {
    let read = Arc::clone(registry);
    meter
        .u64_observable_counter("semaffore.segment.unknown")
        .with_unit("{lookup}")
        .with_description(
            "Lookups of lookup segments left unknown by a failed lookup, by reason; not counted: a missing set under \
             missingKey unknown, and snapshot segments",
        )
        .with_callback(move |observer| {
            for (connection, counts) in segment_counts(&read) {
                for (reason, count) in counts.unknown().filter(|(_, count)| *count > 0) {
                    observer.observe(
                        count,
                        &[
                            KeyValue::new(CONNECTION, connection.clone()),
                            KeyValue::new("semaphore.segment.reason", reason),
                        ],
                    );
                }
            }
        })
        .build();
    let read = Arc::clone(registry);
    meter
        .u64_observable_counter("semaffore.segment.breaker.transitions")
        .with_unit("{transition}")
        .with_description("Changes of state of the circuit breakers, by the state entered")
        .with_callback(move |observer| {
            for (connection, counts) in segment_counts(&read) {
                for (state, count) in counts.transitions().filter(|(_, count)| *count > 0) {
                    observer.observe(
                        count,
                        &[
                            KeyValue::new(CONNECTION, connection.clone()),
                            KeyValue::new("semaphore.segment.breaker.state", state),
                        ],
                    );
                }
            }
        })
        .build();
}

/// Lookups refused by the cap on the calls of their connection; a series shows from its first refusal on.
fn refusals(meter: &Meter, registry: &Arc<Registry>) {
    let read = Arc::clone(registry);
    meter
        .u64_observable_counter("semaffore.segment.concurrency.refused")
        .with_unit("{lookup}")
        .with_description(
            "Lookups not sent to the store because the connection had its limit of calls out",
        )
        .with_callback(move |observer| {
            for (connection, counts) in segment_counts(&read) {
                if counts.refused > 0 {
                    observer.observe(counts.refused, &[KeyValue::new(CONNECTION, connection)]);
                }
            }
        })
        .build();
}

/// The histogram of the store calls of the lookups.
#[derive(Debug)]
struct LookupDuration(Histogram<f64>);

impl LookupTimer for LookupDuration {
    fn ran(&self, connection: &Arc<str>, took: Duration, outcome: LookupOutcome) {
        self.0.record(
            took.as_secs_f64(),
            &[
                KeyValue::new(CONNECTION, StringValue::from(Arc::clone(connection))),
                KeyValue::new("semaphore.segment.lookup.outcome", outcome.word()),
            ],
        );
    }
}

fn wide(count: usize) -> u64 {
    u64::try_from(count).unwrap_or(u64::MAX)
}
