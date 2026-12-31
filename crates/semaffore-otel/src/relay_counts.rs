//! The counts of the parts of the relay that are not a flag set, a store or an exporter. As the rest of the state of
//! the relay, each value is read when the metrics are exported.

use std::sync::Arc;

use opentelemetry::KeyValue;
use opentelemetry::metrics::{Meter, MeterProvider as _};
use semaffore_core::{BoundedCheck, Status};
use semaffore_usage::UsageLedger;

use crate::RuntimeMetrics;

const FLAG_SOURCE_CONNECTION: &str = "semaphore.flagsource.connection";
const LISTENER: &str = "semaphore.listener";

/// Name, unit and description of an instrument.
type Named = (&'static str, &'static str, &'static str);

/// What the data collector holds and has refused, at one moment.
///
/// ```
/// use semaffore_otel::CollectorCounts;
///
/// assert_eq!(CollectorCounts::default().refused, 0);
/// ```
#[derive(Debug, Clone, Copy, Default)]
pub struct CollectorCounts {
    /// Requests refused because the bytes for bodies were taken.
    pub refused: u64,
    /// Requests that waited to be decoded.
    pub waited: u64,
    /// Bytes for bodies that no request holds.
    pub free_bytes: u64,
    /// Flag sets that hold a share of those bytes.
    pub shares: u64,
    /// Writes of the table of shares.
    pub share_writes: u64,
}

/// The connections of one listener, at one moment.
///
/// ```
/// use semaffore_otel::ListenerCounts;
///
/// let api = ListenerCounts { listener: "api", ..ListenerCounts::default() };
/// assert_eq!(api.handshake_failures, None);
/// ```
#[derive(Debug, Clone, Copy, Default)]
pub struct ListenerCounts {
    /// `api` or `ops`.
    pub listener: &'static str,
    /// Connections accepted with `TCP_NODELAY` in effect.
    pub no_delay: u64,
    /// TLS handshakes that did not complete; none for a listener without TLS.
    pub handshake_failures: Option<u64>,
}

type ReadCollector = Arc<dyn Fn() -> CollectorCounts + Send + Sync>;
type CollectorValue = fn(&CollectorCounts) -> u64;

fn wide(count: usize) -> u64 {
    u64::try_from(count).unwrap_or(u64::MAX)
}

/// The lanes of the flag sources and the request limits of their connections.
pub(crate) fn flag_sources(meter: &Meter, status: &Arc<Status>) {
    let read = Arc::clone(status);
    meter
        .u64_observable_gauge("semaffore.flagsource.lanes")
        .with_unit("{task}")
        .with_description("Tasks that read the flag sources and run now")
        .with_callback(move |observer| observer.observe(wide(read.lanes().live()), &[]))
        .build();
    let read = Arc::clone(status);
    meter
        .u64_observable_counter("semaffore.flagsource.lanes.started")
        .with_unit("{task}")
        .with_description("Tasks started to read the flag sources")
        .with_callback(move |observer| observer.observe(read.lanes().started(), &[]))
        .build();
    let read = Arc::clone(status);
    meter
        .u64_observable_counter("semaffore.flagsource.requests.refused")
        .with_unit("{request}")
        .with_description(
            "Requests not made because the request limit of the connection was reached",
        )
        .with_callback(move |observer| {
            for limit in read.request_limits() {
                let connection = KeyValue::new(FLAG_SOURCE_CONNECTION, limit.connection.clone());
                observer.observe(limit.limit.refused(), &[connection]);
            }
        })
        .build();
}

impl RuntimeMetrics {
    /// Export the checks that clients asked for and that run (`semaffore.configsync.checks.running`).
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::Duration;
    ///
    /// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    /// use semaffore_core::{BoundedCheck, Elapsed, Monotonic, Places, TimerWaiter, Waiter};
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
    /// let waiter: Arc<dyn Waiter> = Arc::new(TimerWaiter);
    /// let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
    /// let places = Arc::new(Places::new(1, Duration::ZERO, &clock, &waiter));
    /// let second = Duration::from_secs(1);
    /// let check = BoundedCheck::new(places, second, (waiter.clone(), waiter), clock, second);
    /// metrics.observe_config_checks(&Arc::new(check));
    /// ```
    pub fn observe_config_checks(&self, checks: &Arc<BoundedCheck>) {
        let meter = self.meter_provider().meter("semaffore.relay");
        let checks = Arc::clone(checks);
        meter
            .u64_observable_gauge("semaffore.configsync.checks.running")
            .with_unit("{check}")
            .with_description(
                "Checks for a newer configuration that clients asked for and that run",
            )
            .with_callback(move |observer| observer.observe(wide(checks.running()), &[]))
            .build();
    }

    /// Export what the ledger of the usage counts holds (`semaffore.usage.ledger.*`).
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    /// use semaffore_usage::UsageLedger;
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
    /// metrics.observe_usage_ledger(&Arc::new(UsageLedger::new()));
    /// ```
    pub fn observe_usage_ledger(&self, ledger: &Arc<UsageLedger>) {
        let meter = self.meter_provider().meter("semaffore.relay");
        let read = Arc::clone(ledger);
        meter
            .u64_observable_gauge("semaffore.usage.ledger.flags")
            .with_unit("{flag}")
            .with_description("Flags that have a usage counter")
            .with_callback(move |observer| observer.observe(wide(read.counters()), &[]))
            .build();
        let read = Arc::clone(ledger);
        meter
            .u64_observable_gauge("semaffore.usage.ledger.sets")
            .with_unit("{set}")
            .with_description("Sets of usage counters held, one for each loaded flag set")
            .with_callback(move |observer| observer.observe(wide(read.sets()), &[]))
            .build();
        let read = Arc::clone(ledger);
        meter
            .u64_observable_counter("semaffore.usage.ledger.registrations")
            .with_unit("{set}")
            .with_description("Sets of usage counters made")
            .with_callback(move |observer| observer.observe(read.registrations(), &[]))
            .build();
    }

    /// Export the refusals, the waits and the byte budget of the data collector (`semaffore.collector.*`).
    ///
    /// ```
    /// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
    /// use semaffore_otel::{CollectorCounts, RuntimeMetrics, Settings, Variables};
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
    /// metrics.observe_collector(CollectorCounts::default);
    /// ```
    pub fn observe_collector(&self, read: impl Fn() -> CollectorCounts + Send + Sync + 'static) {
        let read: ReadCollector = Arc::new(read);
        let meter = self.meter_provider().meter("semaffore.collector");
        collector_counters(&meter, &read);
        collector_gauges(&meter, &read);
    }

    /// Export what each listener counts of its connections: those accepted with `TCP_NODELAY` in effect
    /// (`semaffore.http.server.connections.no_delay`) and the TLS handshakes that did not complete
    /// (`semaffore.http.server.tls.handshake_failures`).
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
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
    /// metrics.observe_listeners(Arc::new(Vec::new));
    /// ```
    pub fn observe_listeners(&self, read: Arc<dyn Fn() -> Vec<ListenerCounts> + Send + Sync>) {
        let meter = self.meter_provider().meter("semaffore.relay");
        let counted = Arc::clone(&read);
        meter
            .u64_observable_counter("semaffore.http.server.connections.no_delay")
            .with_unit("{connection}")
            .with_description("Connections accepted that send without delay (TCP_NODELAY)")
            .with_callback(move |observer| {
                for counts in counted() {
                    let listener = KeyValue::new(LISTENER, counts.listener);
                    observer.observe(counts.no_delay, &[listener]);
                }
            })
            .build();
        meter
            .u64_observable_counter("semaffore.http.server.tls.handshake_failures")
            .with_unit("{handshake}")
            .with_description("TLS handshakes that did not complete")
            .with_callback(move |observer| {
                for counts in read() {
                    if let Some(failures) = counts.handshake_failures {
                        let listener = KeyValue::new(LISTENER, counts.listener);
                        observer.observe(failures, &[listener]);
                    }
                }
            })
            .build();
    }
}

fn collector_counters(meter: &Meter, read: &ReadCollector) {
    let counters: [(Named, CollectorValue); 3] = [
        (
            (
                "semaffore.collector.refused",
                "{request}",
                "Requests refused because the bytes for bodies were taken",
            ),
            |counts| counts.refused,
        ),
        (
            (
                "semaffore.collector.waited",
                "{request}",
                "Requests that waited for other bodies to be decoded",
            ),
            |counts| counts.waited,
        ),
        (
            (
                "semaffore.collector.budget.share_writes",
                "{write}",
                "Writes of the table of the shares of the flag sets",
            ),
            |counts| counts.share_writes,
        ),
    ];
    for ((name, unit, description), value) in counters {
        let read = Arc::clone(read);
        meter
            .u64_observable_counter(name)
            .with_unit(unit)
            .with_description(description)
            .with_callback(move |observer| observer.observe(value(&read()), &[]))
            .build();
    }
}

fn collector_gauges(meter: &Meter, read: &ReadCollector) {
    let gauges: [(Named, CollectorValue); 2] = [
        (
            (
                "semaffore.collector.budget.free",
                "By",
                "Bytes for request bodies that no request holds",
            ),
            |counts| counts.free_bytes,
        ),
        (
            (
                "semaffore.collector.budget.shares",
                "{share}",
                "Flag sets that hold a share of the bytes for request bodies",
            ),
            |counts| counts.shares,
        ),
    ];
    for ((name, unit, description), value) in gauges {
        let read = Arc::clone(read);
        meter
            .u64_observable_gauge(name)
            .with_unit(unit)
            .with_description(description)
            .with_callback(move |observer| observer.observe(value(&read()), &[]))
            .build();
    }
}
