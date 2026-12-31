//! The OpenTelemetry adapter: OTLP traces behind the core's tracing port, and process and tokio runtime metrics.
//!
//! Go to Rust map: `internal/relay/api/opentelemetry` (`OtelService.InitTracing`, `InitMetrics`, `Shutdown`),
//! `pkgs/tracing` (`Background`, `RequestSpanOptions`) and the server span of `huma-middleware/middleware/tracing`
//! (`server.serve`, `startAttrs`, `spanStatus`).

pub mod export_state;
mod metrics;
mod propagator;
mod relay_counts;
mod relay_metrics;
mod resource;
mod sampler;
mod store_metrics;
mod tracer;
mod variables;

pub use metrics::{RuntimeMetrics, metrics_enabled, ticks_to_f64};
pub use propagator::{build_propagator, propagator_fields, supported_propagators};
pub use relay_counts::{CollectorCounts, ListenerCounts};
pub use relay_metrics::{S3Counts, StreamCounts, TransportCounts, WebSocketCounts};
pub use resource::{build_resource, parse_resource_attributes};
pub use sampler::SamplerChoice;
pub use tracer::{OtelTracer, Settings, enabled, signal_on};
pub use variables::{NAMES, Variables};

use std::collections::BTreeMap;

use opentelemetry_sdk::Resource;
use thiserror::Error;

/// Why the OpenTelemetry setup failed.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Error)]
#[non_exhaustive]
pub enum OtelError {
    /// The OTLP exporter could not be built.
    #[error("building the OTLP exporter: {0}")]
    Exporter(String),
    /// The runtime metrics could not be started.
    #[error("starting the runtime metrics: {0}")]
    Metrics(String),
}

/// What a failed exporter build says: the text of the SDK error can quote the endpoint, which can carry a user name,
/// a password or a token in its query, so it is never shown (the file or the variable is where to look).
pub(crate) const BUILD_FAILED: &str =
    "the endpoint is not usable (check the endpoint and its variables; the value is not shown)";

pub(crate) const DEFAULT_SERVICE: &str = "semaffore";

/// How long an export may take when no variable says: ten seconds (OpenTelemetry specification).
pub const DEFAULT_EXPORT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// The timeout of an export from the values of the two standard variables.
///
/// `OTEL_EXPORTER_OTLP_<SIGNAL>_TIMEOUT` and `OTEL_EXPORTER_OTLP_TIMEOUT` hold whole milliseconds; the one of the signal
/// wins, as in the Go exporters. A value that is not a positive integer is ignored, as Go ignores one it cannot read, and the next one or the default of [`DEFAULT_EXPORT_TIMEOUT`] stands.
#[must_use]
pub fn export_timeout(signal: Option<&str>, general: Option<&str>) -> std::time::Duration {
    [signal, general]
        .into_iter()
        .flatten()
        .filter_map(|text| text.trim().parse::<u64>().ok())
        .find(|millis| *millis > 0)
        .map_or(DEFAULT_EXPORT_TIMEOUT, std::time::Duration::from_millis)
}

/// The timeout of the exports of one signal (`TRACES`, `METRICS`) from `variables`.
pub(crate) fn timeout_of(signal: &str, variables: &Variables) -> std::time::Duration {
    export_timeout(
        variables.get(&format!("OTEL_EXPORTER_OTLP_{signal}_TIMEOUT")),
        variables.get("OTEL_EXPORTER_OTLP_TIMEOUT"),
    )
}

/// Parse `OTEL_EXPORTER_OTLP_*HEADERS` (`key=value,key2=value2`) into a sorted map.
///
/// Entries without `=` or with an empty key are skipped; later entries for the same key win.
///
/// ```
/// let headers = semaffore_otel::parse_headers("x-team=core, x-mode=fast");
/// assert_eq!(headers.get("x-team").map(String::as_str), Some("core"));
/// assert_eq!(headers.get("x-mode").map(String::as_str), Some("fast"));
/// ```
#[must_use]
pub fn parse_headers(raw: &str) -> BTreeMap<String, String> {
    raw.split(',')
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            let key = key.trim();
            (!key.is_empty()).then(|| (key.to_owned(), value.trim().to_owned()))
        })
        .collect()
}

/// The exporter headers for one signal (`TRACES`, `METRICS`) from `variables`.
///
/// The signal-specific variable wins over `OTEL_EXPORTER_OTLP_HEADERS`, matching Go exporters.
///
/// ```
/// let variables = semaffore_otel::Variables::read(|name| {
///     (name == "OTEL_EXPORTER_OTLP_HEADERS").then(|| "a=1".to_owned())
/// });
/// assert!(semaffore_otel::export_headers("TRACES", &variables).contains_key("a"));
/// ```
#[must_use]
pub fn export_headers(signal: &str, variables: &Variables) -> BTreeMap<String, String> {
    variables
        .get(&format!("OTEL_EXPORTER_OTLP_{signal}_HEADERS"))
        .or_else(|| variables.get("OTEL_EXPORTER_OTLP_HEADERS"))
        .map_or_default(parse_headers)
}

/// Whether the exporter sends a header with this value of [`export_headers`].
///
/// It percent-decodes the value, keeps it
/// as written where an escape is malformed or the result is no UTF-8, and sends visible ASCII only.
///
/// ```
/// assert!(semaffore_otel::sends_header_value("a%20b"));
/// assert!(!semaffore_otel::sends_header_value("a%0Ab"));
/// ```
#[must_use]
pub fn sends_header_value(value: &str) -> bool {
    // the hex parser of the exporter takes a sign: `%+5` is `%05` to it
    let unsigned = value.replace("%+", "%0");
    let well_formed = unsigned.split('%').skip(1).all(|after| {
        let digits = after.bytes().take(2).filter(u8::is_ascii_hexdigit);
        digits.count() == 2
    });
    let decoded = well_formed
        .then(|| percent_encoding::percent_decode_str(&unsigned).decode_utf8())
        .and_then(Result::ok);
    http::HeaderValue::from_str(decoded.as_deref().unwrap_or(value)).is_ok()
}

/// The resource of the relay, built without reading process environment globals.
pub(crate) fn resource(
    service_name: Option<&str>,
    version: &str,
    variables: &Variables,
) -> Resource {
    build_resource(service_name, version, variables)
}

/// The endpoint of the file when the HTTP exporter can use it. semaphore accepts `host:port` at load but its default
/// (HTTP) exporter cannot read it: the SDK logs that the URL is invalid and sends to its default endpoint. The same
/// here: the value is not used and not quoted (it can carry a token), the default endpoint of the SDK stands.
pub(crate) fn usable_endpoint(endpoint: Option<&str>) -> Option<&str> {
    let endpoint = endpoint?;
    let Some(warning) = endpoint_warning(endpoint) else {
        return Some(endpoint);
    };
    tracing::warn!("{warning}");
    None
}

/// What is told of an `observability.tracing.otlpEndpoint` that the exporter cannot use. The value is not in the text.
///
/// ```
/// assert!(semaffore_otel::endpoint_warning("http://localhost:4318").is_none());
/// assert!(semaffore_otel::endpoint_warning("localhost:4317").is_some());
/// ```
#[must_use]
pub fn endpoint_warning(endpoint: &str) -> Option<&'static str> {
    (!endpoint.contains("://")).then_some(
        "observability.tracing.otlpEndpoint is not a URL (host:port needs the gRPC protocol, which this relay does not speak): the default OTLP endpoint is used",
    )
}

/// The URL of an OTLP signal for a base endpoint.
///
/// The signal path (`v1/traces`, `v1/metrics`) goes on the path of the base. A query and a fragment are not sent: the
/// Go exporter builds the URL of a base endpoint (the file's one is handed to it as `OTEL_EXPORTER_OTLP_ENDPOINT`)
/// from its scheme, host and path.
#[must_use]
pub fn signal_url(base: &str, path: &str) -> String {
    format!("{}/{path}", without_query(base).trim_end_matches('/'))
}

fn without_query(url: &str) -> &str {
    url.split(['?', '#']).next().unwrap_or_default()
}

/// The URL the exporter of `signal` (`TRACES`, `METRICS`) posts to when a URL is given: the file's base first (it
/// replaces the variables, as in semaphore), then the variable of the signal as it is, then the general base. No URL is
/// sent with its query, as the Go exporter builds it.
pub(crate) fn signal_endpoint(
    file: Option<&str>,
    (signal, path): (&str, &str),
    variables: &Variables,
) -> Option<String> {
    if let Some(base) = usable_endpoint(file) {
        return Some(signal_url(base, path));
    }
    if let Some(own) = variables
        .get(&format!("OTEL_EXPORTER_OTLP_{signal}_ENDPOINT"))
        .filter(|url| url.contains("://"))
    {
        let url = without_query(own);
        // a URL with no path part posts to the root
        let has_path = url
            .split_once("://")
            .is_some_and(|(_, rest)| rest.contains('/'));
        return Some(if has_path {
            url.to_owned()
        } else {
            format!("{url}/")
        });
    }
    variables
        .get("OTEL_EXPORTER_OTLP_ENDPOINT")
        .filter(|url| url.contains("://"))
        .map(|base| signal_url(base, path))
}

/// The HTTP client of the OTLP exporters: rustls with the system roots (what Go uses: `SSL_CERT_FILE` and the system
/// store), plus the CA certificate of `OTEL_EXPORTER_OTLP_CERTIFICATE` when the caller read one. It notes what a
/// failed request was, for the state lines of the export. It follows no redirect: the headers of the operator can hold
/// a token, and only the standard credential headers would be dropped on the way to another host.
pub(crate) fn http_client(
    ca_pem: Option<&[u8]>,
    timeout: std::time::Duration,
) -> Result<
    (
        export_state::ObservingClient,
        std::sync::Arc<export_state::Observed>,
    ),
    OtelError,
> {
    let mut builder = reqwest::blocking::Client::builder()
        .timeout(timeout)
        .redirect(reqwest::redirect::Policy::none());
    if let Some(pem) = ca_pem {
        let certificate = reqwest::Certificate::from_pem(pem)
            .map_err(|_| OtelError::Exporter("the CA certificate is not valid PEM".to_owned()))?;
        builder = builder.add_root_certificate(certificate);
    }
    let client = builder
        .build()
        .map_err(|_| OtelError::Exporter("building the HTTP client failed".to_owned()))?;
    let observed = std::sync::Arc::new(export_state::Observed::default());
    Ok((
        export_state::ObservingClient::new(client, std::sync::Arc::clone(&observed)),
        observed,
    ))
}

/// Why shutting down a telemetry signal failed.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ShutdownError {
    /// Flushing or stopping the OpenTelemetry SDK provider failed.
    #[error("{0}")]
    Provider(String),
}

/// Outcome of [`shutdown_bounded`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShutdownOutcome {
    /// Both signals finished shutting down within the bound.
    Completed {
        /// Result of shutting down the tracer, when enabled.
        traces: SignalShutdown,
        /// Result of shutting down the meter provider, when enabled.
        metrics: SignalShutdown,
    },
    /// The bound expired before shutdown finished.
    TimedOut,
    /// The shutdown worker exited without reporting a result, for example after a panic.
    WorkerFailed,
    /// No OS thread could be spawned to run the blocking SDK shutdown.
    NoThread,
}

/// Result of shutting down a single telemetry signal (`None` when that signal was not enabled).
pub type SignalShutdown = Option<Result<(), ShutdownError>>;

/// Run trace and metric shutdowns sequentially, sharing one `bound` measured by `clock`.
///
/// Metrics receive whatever remains of `bound` after traces finish. Both closures run even if
/// trace shutdown returns an error.
///
/// ```
/// use std::time::Duration;
/// use semaffore_core::Monotonic;
/// use semaffore_otel::shutdown_pair;
///
/// let clock = Monotonic::start();
/// let (traces, metrics) = shutdown_pair(
///     Some(|_left| Ok(())),
///     Some(|_left| Ok(())),
///     Duration::from_secs(3),
///     &clock,
/// );
/// assert_eq!(traces, Some(Ok(())));
/// assert_eq!(metrics, Some(Ok(())));
/// ```
#[must_use]
pub fn shutdown_pair<T, M>(
    traces: Option<T>,
    metrics: Option<M>,
    bound: std::time::Duration,
    clock: &dyn semaffore_core::Elapsed,
) -> (SignalShutdown, SignalShutdown)
where
    T: FnOnce(std::time::Duration) -> Result<(), ShutdownError>,
    M: FnOnce(std::time::Duration) -> Result<(), ShutdownError>,
{
    let started = clock.elapsed();
    let traces = traces.map(|stop| stop(bound));
    let spent = clock.elapsed().saturating_sub(started);
    let metrics = metrics.map(|stop| stop(bound.saturating_sub(spent)));
    (traces, metrics)
}

/// Flush and stop the OpenTelemetry providers on a dedicated thread within `bound`.
///
/// The SDK does not strictly hold its own deadline when a collector accepts a connection and stays
/// silent, so shutdown runs off the async runtime and is abandoned once `waiter` reaches `bound`.
///
/// ```
/// # let rt = tokio::runtime::Builder::new_current_thread().enable_time().build().unwrap();
/// # rt.block_on(async {
/// use std::sync::Arc;
/// use std::time::Duration;
/// use semaffore_core::TimerWaiter;
/// use semaffore_core::Monotonic;
/// use semaffore_otel::{ShutdownOutcome, shutdown_bounded};
///
/// let outcome = shutdown_bounded(
///     None,
///     None,
///     Duration::from_secs(1),
///     Arc::new(Monotonic::start()),
///     &TimerWaiter,
/// )
/// .await;
/// assert_eq!(
///     outcome,
///     ShutdownOutcome::Completed {
///         traces: None,
///         metrics: None,
///     }
/// );
/// # });
/// ```
pub async fn shutdown_bounded(
    traces: Option<std::sync::Arc<OtelTracer>>,
    metrics: Option<RuntimeMetrics>,
    bound: std::time::Duration,
    clock: std::sync::Arc<dyn semaffore_core::Elapsed>,
    waiter: &dyn semaffore_core::Waiter,
) -> ShutdownOutcome {
    let (done, ended) = tokio::sync::oneshot::channel();
    let spawned = std::thread::Builder::new()
        .name("telemetry-shutdown".to_owned())
        .spawn(move || {
            let outcome = shutdown_pair(
                traces.map(|otel| move |left| otel.shutdown(left)),
                metrics.map(|provider| move |left| provider.shutdown(left)),
                bound,
                clock.as_ref(),
            );
            let _ = done.send(outcome);
        });
    if spawned.is_err() {
        return ShutdownOutcome::NoThread;
    }
    tokio::select! {
        result = ended => result.map_or(ShutdownOutcome::WorkerFailed, |(traces, metrics)| {
            ShutdownOutcome::Completed { traces, metrics }
        }),
        () = waiter.wait(bound) => ShutdownOutcome::TimedOut,
    }
}
