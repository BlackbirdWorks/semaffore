//! The state lines of the export (Go `withExportState` and `stateExporter`).
//!
//! They tell the first batch that was delivered, the
//! export starting to fail (one warning however many batches fail, a reminder every fifteen minutes) and its recovery.
//! A line carries a class and a fixed cause, never the text of the client: that text can hold the URL.

use std::sync::atomic::{AtomicU8, AtomicU16, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use http::{Request, Response};
use opentelemetry_http::{HttpClient, HttpError};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::Temporality;
use opentelemetry_sdk::metrics::data::ResourceMetrics;
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::trace::{SpanData, SpanExporter};
use semaffore_core::{Elapsed, Monotonic};

/// The time after which an export that keeps failing logs a reminder (Go `exportRemindEvery`).
const REMIND_EVERY: Duration = Duration::from_mins(15);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Signal {
    Traces,
    Metrics,
}

/// The closed set of failure classes an operator can act on (Go `connectcheck.Class`, the ones an export can have).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    Refused,
    Timeout,
    Dns,
    Tls,
    Redirect,
    Other,
}

impl Class {
    /// The class of a client error, from the words of its whole chain (the text itself is never logged).
    fn of(error: &(dyn std::error::Error + 'static)) -> Self {
        let mut text = String::new();
        let mut refused = false;
        let mut timed_out = false;
        let mut source: Option<&(dyn std::error::Error + 'static)> = Some(error);
        while let Some(current) = source {
            text.push_str(&current.to_string().to_ascii_lowercase());
            text.push(' ');
            text.push_str(&format!("{current:?}").to_ascii_lowercase());
            if let Some(io) = current.downcast_ref::<std::io::Error>() {
                refused |= io.kind() == std::io::ErrorKind::ConnectionRefused;
                timed_out |= io.kind() == std::io::ErrorKind::TimedOut;
            }
            if let Some(http) = current.downcast_ref::<reqwest::Error>() {
                timed_out |= http.is_timeout();
            }
            source = current.source();
        }
        let has = |words: &[&str]| words.iter().any(|w| text.contains(w));
        if has(&[
            "certificate",
            "tls",
            "handshake",
            "unknownissuer",
            "invalid peer",
        ]) {
            Self::Tls
        } else if has(&[
            "dns error",
            "failed to lookup",
            "name or service",
            "resolve",
        ]) {
            Self::Dns
        } else if refused || has(&["refused"]) {
            Self::Refused
        } else if timed_out || has(&["timed out", "timeout", "deadline"]) {
            Self::Timeout
        } else {
            Self::Other
        }
    }

    const fn code(self) -> u8 {
        match self {
            Self::Other => 0,
            Self::Refused => 1,
            Self::Timeout => 2,
            Self::Dns => 3,
            Self::Tls => 4,
            Self::Redirect => 5,
        }
    }

    const fn from_code(code: u8) -> Self {
        match code {
            1 => Self::Refused,
            2 => Self::Timeout,
            3 => Self::Dns,
            4 => Self::Tls,
            5 => Self::Redirect,
            _ => Self::Other,
        }
    }

    const fn name(self) -> &'static str {
        match self {
            Self::Refused => "refused",
            Self::Timeout => "timeout",
            Self::Dns => "dns",
            Self::Tls => "tls",
            Self::Redirect => "redirect",
            Self::Other => "other",
        }
    }

    /// What the class means (Go `connectcheck.Cause`).
    const fn cause(self) -> &'static str {
        match self {
            Self::Refused => {
                "nothing listens at the address: check the host, the port and the firewall"
            }
            Self::Timeout => {
                "no answer within the bound: check the route to the address and the firewall"
            }
            Self::Dns => "the name does not resolve: check the host name and the DNS of the relay",
            Self::Tls => {
                "the TLS handshake failed: check the https endpoint and the CA bundle of the relay"
            }
            Self::Redirect => {
                "the collector answered with a redirect, which is refused: set the endpoint to the final address"
            }
            Self::Other => "the export failed",
        }
    }
}

/// What the HTTP client saw of the last failed request: its class and the status of the answer (0 when none).
#[derive(Debug, Default)]
pub struct Observed {
    class: AtomicU8,
    status: AtomicU16,
}

/// The HTTP client of the exporters: it sends through `reqwest` and notes what a failure was, because the SDK
/// reduces the error to "network error".
#[derive(Debug)]
pub struct ObservingClient {
    inner: reqwest::blocking::Client,
    observed: Arc<Observed>,
}

impl ObservingClient {
    /// Wrap the exporter or the client; the state lines go to the log.
    #[must_use]
    pub const fn new(inner: reqwest::blocking::Client, observed: Arc<Observed>) -> Self {
        Self { inner, observed }
    }
}

#[async_trait]
impl HttpClient for ObservingClient {
    async fn send_bytes(&self, request: Request<Bytes>) -> Result<Response<Bytes>, HttpError> {
        let result = HttpClient::send_bytes(&self.inner, request).await;
        match &result {
            Ok(response) if response.status().is_success() => {
                self.observed
                    .class
                    .store(Class::Other.code(), Ordering::Relaxed);
                self.observed.status.store(0, Ordering::Relaxed);
            }
            Ok(response) => {
                let class = if response.status().is_redirection() {
                    Class::Redirect
                } else {
                    Class::Other
                };
                self.observed.class.store(class.code(), Ordering::Relaxed);
                self.observed
                    .status
                    .store(response.status().as_u16(), Ordering::Relaxed);
            }
            Err(error) => {
                let status = error
                    .downcast_ref::<reqwest::Error>()
                    .and_then(reqwest::Error::status)
                    .map_or(0, |code| code.as_u16());
                self.observed
                    .class
                    .store(Class::of(error.as_ref()).code(), Ordering::Relaxed);
                self.observed.status.store(status, Ordering::Relaxed);
            }
        }
        result
    }
}

#[derive(Debug, Default)]
struct Inner {
    last_told: Option<Duration>,
    failed: u32,
    working: bool,
    failing: bool,
}

/// What an export tells about its state, once per change.
struct State {
    signal: Signal,
    observed: Arc<Observed>,
    clock: Arc<dyn Elapsed>,
    inner: Mutex<Inner>,
}

impl std::fmt::Debug for State {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("State")
            .field("signal", &self.signal)
            .field("observed", &self.observed)
            .finish_non_exhaustive()
    }
}

impl State {
    fn new(signal: Signal, observed: Arc<Observed>, clock: Arc<dyn Elapsed>) -> Self {
        Self {
            signal,
            observed,
            clock,
            inner: Mutex::new(Inner::default()),
        }
    }

    fn log_success(&self, items: usize, recovered_from: Option<u32>) {
        match (self.signal, recovered_from) {
            (Signal::Traces, Some(failed)) => {
                tracing::info!(
                    failedBatches = failed,
                    spans = items,
                    "trace export recovered"
                );
            }
            (Signal::Traces, None) => {
                tracing::info!(spans = items, "trace export delivered its first batch");
            }
            (Signal::Metrics, Some(failed)) => {
                tracing::info!(
                    signal = "metrics",
                    failedBatches = failed,
                    items,
                    "metric export recovered"
                );
            }
            (Signal::Metrics, None) => {
                tracing::info!(
                    signal = "metrics",
                    items,
                    "metric export delivered its first batch"
                );
            }
        }
    }

    fn log_failure(&self, class: Class, failed: u32, status: u16) {
        match (self.signal, status) {
            (Signal::Traces, 0) => {
                tracing::warn!(
                    error = class.name(),
                    cause = class.cause(),
                    failedBatches = failed,
                    "trace export is failing: spans are dropped until it recovers"
                );
            }
            (Signal::Traces, http_status) => {
                tracing::warn!(
                    error = class.name(),
                    cause = class.cause(),
                    failedBatches = failed,
                    httpStatus = http_status,
                    "trace export is failing: spans are dropped until it recovers"
                );
            }
            (Signal::Metrics, 0) => {
                tracing::warn!(
                    signal = "metrics",
                    error = class.name(),
                    cause = class.cause(),
                    failedBatches = failed,
                    "metric export is failing: metrics are dropped until it recovers"
                );
            }
            (Signal::Metrics, http_status) => {
                tracing::warn!(
                    signal = "metrics",
                    error = class.name(),
                    cause = class.cause(),
                    failedBatches = failed,
                    httpStatus = http_status,
                    "metric export is failing: metrics are dropped until it recovers"
                );
            }
        }
    }

    fn note(&self, items: usize, failed: bool) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if !failed {
            if inner.failing {
                self.log_success(items, Some(inner.failed));
            } else if !inner.working {
                self.log_success(items, None);
            }
            *inner = Inner {
                working: true,
                ..Inner::default()
            };
            return;
        }
        inner.failed = inner.failed.saturating_add(1);
        let now = self.clock.elapsed();
        if inner.failing
            && inner
                .last_told
                .is_some_and(|told| now.saturating_sub(told) < REMIND_EVERY)
        {
            return;
        }
        inner.failing = true;
        inner.last_told = Some(now);
        let class = Class::from_code(self.observed.class.load(Ordering::Relaxed));
        let status = self.observed.status.load(Ordering::Relaxed);
        self.log_failure(class, inner.failed, status);
    }
}

/// An exporter that tells the state of its export: the shared body of [`StateSpanExporter`] (`TRACES` is true) and
/// [`StateMetricExporter`] (false), which are the names to use.
///
/// ```
/// use std::sync::Arc;
/// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
/// use semaffore_otel::export_state::{Observed, StateExporter};
///
/// let _exporter: StateExporter<InMemoryMetricExporter, false> =
///     StateExporter::new(InMemoryMetricExporter::default(), Arc::new(Observed::default()));
/// ```
#[derive(Debug)]
pub struct StateExporter<E, const TRACES: bool> {
    inner: E,
    state: State,
}

/// A span exporter that tells the state of the export. A failed batch is told here and returned as delivered, so the
/// SDK does not log it again for every batch with the text of the client.
///
/// ```
/// use std::sync::Arc;
/// use opentelemetry_sdk::trace::InMemorySpanExporter;
/// use semaffore_core::Monotonic;
/// use semaffore_otel::export_state::{Observed, StateSpanExporter};
///
/// let _exporter = StateSpanExporter::with_clock(
///     InMemorySpanExporter::default(),
///     Arc::new(Observed::default()),
///     Arc::new(Monotonic::start()),
/// );
/// ```
pub type StateSpanExporter<E> = StateExporter<E, true>;

/// The same for the metric exporter.
///
/// ```
/// use std::sync::Arc;
/// use opentelemetry_sdk::metrics::InMemoryMetricExporter;
/// use semaffore_core::Monotonic;
/// use semaffore_otel::export_state::{Observed, StateMetricExporter};
///
/// let _exporter = StateMetricExporter::with_clock(
///     InMemoryMetricExporter::default(),
///     Arc::new(Observed::default()),
///     Arc::new(Monotonic::start()),
/// );
/// ```
pub type StateMetricExporter<E> = StateExporter<E, false>;

impl<E, const TRACES: bool> StateExporter<E, TRACES> {
    /// Wrap `inner` using the monotonic wall clock; the state lines go to the log.
    #[must_use]
    pub fn new(inner: E, observed: Arc<Observed>) -> Self {
        Self::with_clock(inner, observed, Arc::new(Monotonic::start()))
    }

    /// Wrap `inner` using an injected `clock` for reminder interval accounting.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use opentelemetry_sdk::trace::InMemorySpanExporter;
    /// use semaffore_core::Monotonic;
    /// use semaffore_otel::export_state::{Observed, StateSpanExporter};
    ///
    /// let _exporter = StateSpanExporter::with_clock(
    ///     InMemorySpanExporter::default(),
    ///     Arc::new(Observed::default()),
    ///     Arc::new(Monotonic::start()),
    /// );
    /// ```
    #[must_use]
    pub fn with_clock(inner: E, observed: Arc<Observed>, clock: Arc<dyn Elapsed>) -> Self {
        let signal = if TRACES {
            Signal::Traces
        } else {
            Signal::Metrics
        };
        Self {
            inner,
            state: State::new(signal, observed, clock),
        }
    }
}

impl<E: SpanExporter> SpanExporter for StateSpanExporter<E> {
    async fn export(&self, batch: Vec<SpanData>) -> OTelSdkResult {
        let items = batch.len();
        let result = self.inner.export(batch).await;
        self.state.note(items, result.is_err());
        Ok(())
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.inner.set_resource(resource);
    }
}

impl<E: PushMetricExporter> PushMetricExporter for StateMetricExporter<E> {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        let result = self.inner.export(metrics).await;
        self.state.note(1, result.is_err());
        Ok(())
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn temporality(&self) -> Temporality {
        self.inner.temporality()
    }
}
