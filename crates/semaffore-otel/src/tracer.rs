//! The tracer: Go `OtelService.InitTracing` and the server span of the tracing middleware.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::metrics::{Histogram, MeterProvider as _};
use opentelemetry::propagation::{Extractor, TextMapCompositePropagator, TextMapPropagator};
use opentelemetry::trace::{
    Link, SpanBuilder, SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId,
    TraceState, Tracer as _,
};
use opentelemetry::{Array, Context, KeyValue, StringValue, Value};
use opentelemetry_otlp::{WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::trace::{BatchSpanProcessor, SdkTracer, SdkTracerProvider, SpanExporter};
use semaffore_config::{Sampler, Tracing};
use semaffore_core::{
    Attr, Component, Elapsed, HeaderLookup, Monotonic, Parent, ServerStart, Span, SpanEnd,
    SpanLink, Trace, Tracer,
};

use crate::{
    BUILD_FAILED, OtelError, ShutdownError, Variables, export_headers,
    export_state::StateSpanExporter, http_client, propagator::build_propagator, resource,
    sampler::SamplerChoice, timeout_of,
};

const WORK: &str = "semaphore.work";
const COMPONENT: &str = "semaphore.component";
const SCOPE: &str = "semaphore";
const SERVER_SCOPE: &str = "github.com/blackbirdworks/huma-middleware/middleware/tracing";
const HTTP_DURATION_BOUNDARIES: &[f64] = &[
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0,
];

/// What the tracer is built from.
#[derive(Clone)]
pub struct Settings {
    /// `observability.tracing.otlpEndpoint`; none: `OTEL_EXPORTER_OTLP_ENDPOINT` applies.
    pub endpoint: Option<String>,
    /// `observability.tracing.serviceName`; none: `OTEL_SERVICE_NAME`, then `semaffore`.
    pub service_name: Option<String>,
    /// `observability.tracing.sampler`; none: `OTEL_TRACES_SAMPLER`, then `parentbased_always_on`.
    pub sampler: Option<Sampler>,
    /// `observability.tracing.skipPaths`.
    pub skip_paths: Vec<String>,
    /// `observability.tracing.trustedCaller`.
    pub trusted_caller: bool,
    /// The version of the relay, reported as `service.version`.
    pub version: String,
    /// The PEM of an extra CA certificate for an `https` collector (`OTEL_EXPORTER_OTLP_CERTIFICATE`, read by the
    /// caller); none: the system roots only.
    pub ca_pem: Option<Vec<u8>>,
    /// The `OTEL_*` variables, read once by the caller: the sampler, the endpoint and the service name come from them.
    pub variables: Variables,
}

/// The endpoint can carry user information, so only that it is set is shown.
impl std::fmt::Debug for Settings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            endpoint,
            service_name,
            sampler,
            skip_paths,
            trusted_caller,
            version,
            ca_pem,
            variables,
        } = self;
        f.debug_struct("Settings")
            .field("endpoint", &endpoint.as_ref().map(|_| "<redacted>"))
            .field("service_name", service_name)
            .field("sampler", sampler)
            .field("skip_paths", skip_paths)
            .field("trusted_caller", trusted_caller)
            .field("version", version)
            .field("ca_pem", &ca_pem.as_ref().map(Vec::len))
            .field("variables", variables)
            .finish()
    }
}

impl Settings {
    /// The settings of the `tracing` block (an absent block is the default one).
    #[must_use]
    pub fn from_bootstrap(tracing: Option<&Tracing>, version: &str, variables: Variables) -> Self {
        let none = (None, None, None, &[][..], false);
        let (endpoint, service_name, sampler, skip_paths, trusted_caller) =
            tracing.map_or(none, |t| {
                (
                    t.otlp_endpoint.clone(),
                    t.service_name.clone(),
                    t.sampler,
                    t.skip_paths.as_slice(),
                    t.trusted_caller,
                )
            });
        Self {
            endpoint: endpoint.filter(|e| !e.is_empty()),
            service_name: service_name.filter(|e| !e.is_empty()),
            sampler,
            skip_paths: skip_paths.to_vec(),
            trusted_caller,
            version: version.to_owned(),
            ca_pem: None,
            variables,
        }
    }
}

/// Whether a signal is on (Go `signalOn`).
///
/// `OTEL_SDK_DISABLED` not `true`, the exporter variable of the signal not
/// `none`, and an endpoint (the file, the general variable or the one of the signal) or an exporter variable set.
#[must_use]
pub fn signal_on(
    tracing: Option<&Tracing>,
    variables: &Variables,
    (endpoint_var, exporter_var): (&str, &str),
) -> bool {
    if variables
        .get("OTEL_SDK_DISABLED")
        .is_some_and(|v| v.eq_ignore_ascii_case("true"))
    {
        return false;
    }
    let exporter = variables.get(exporter_var);
    if exporter == Some("none") {
        return false;
    }
    tracing.is_some_and(|t| t.otlp_endpoint.as_ref().is_some_and(|e| !e.is_empty()))
        || variables.get("OTEL_EXPORTER_OTLP_ENDPOINT").is_some()
        || variables.get(endpoint_var).is_some()
        || exporter.is_some()
}

/// Whether tracing is on (Go `Enabled`).
#[must_use]
pub fn enabled(tracing: Option<&Tracing>, variables: &Variables) -> bool {
    signal_on(
        tracing,
        variables,
        ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "OTEL_TRACES_EXPORTER"),
    )
}

/// The exact paths and the prefixes (`/internal/*`) that start no trace (Go `tracing.NewPathSet`).
#[derive(Debug, Default)]
struct SkipPaths {
    exact: Vec<String>,
    prefixes: Vec<String>,
}

impl SkipPaths {
    fn new(entries: &[String]) -> Self {
        let mut set = Self::default();
        for entry in entries {
            match entry.strip_suffix('*') {
                Some(prefix) => set.prefixes.push(prefix.to_owned()),
                None => set.exact.push(entry.clone()),
            }
        }
        set
    }

    fn matches(&self, path: &str) -> bool {
        self.exact.iter().any(|e| e == path)
            || self.prefixes.iter().any(|p| path.starts_with(p.as_str()))
    }
}

/// The OTLP tracer.
pub struct OtelTracer {
    provider: SdkTracerProvider,
    tracer: SdkTracer,
    server_tracer: SdkTracer,
    propagator: TextMapCompositePropagator,
    export_timeout: Duration,
    trusted: bool,
    skip: SkipPaths,
    http_duration: Option<Histogram<f64>>,
    clock: Arc<dyn Elapsed>,
}

impl std::fmt::Debug for OtelTracer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OtelTracer")
            .field("export_timeout", &self.export_timeout)
            .field("trusted", &self.trusted)
            .field("skip", &self.skip)
            .field("http_duration", &self.http_duration.is_some())
            .finish_non_exhaustive()
    }
}

struct Carrier<'a>(&'a dyn HeaderLookup);

impl Extractor for Carrier<'_> {
    // each propagator asks for the headers of its own format; `baggage` is not taken from a caller
    fn get(&self, key: &str) -> Option<&str> {
        (key != "baggage").then(|| self.0.header(key)).flatten()
    }

    // neither trace context nor B3 walks the names
    fn keys(&self) -> Vec<&str> {
        Vec::new()
    }
}

/// The sampler that runs: the file, else the variable, else the SDK default (`SamplerChoice`).
fn chosen(settings: &Settings) -> Option<opentelemetry_sdk::trace::Sampler> {
    SamplerChoice::resolve(
        settings.sampler,
        settings.variables.get("OTEL_TRACES_SAMPLER"),
        settings.variables.get("OTEL_TRACES_SAMPLER_ARG"),
    )
    .map(|choice| choice.sdk())
}

impl OtelTracer {
    /// The tracer that exports over OTLP/HTTP (protobuf) in batches.
    ///
    /// # Errors
    /// [`OtelError::Exporter`] when the exporter cannot be built.
    pub fn otlp(settings: &Settings) -> Result<Self, OtelError> {
        let timeout = timeout_of("TRACES", &settings.variables);
        let (client, observed) = http_client(settings.ca_pem.as_deref(), timeout)?;
        let mut builder = opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_timeout(timeout)
            .with_http_client(client);
        let headers = export_headers("TRACES", &settings.variables);
        if !headers.is_empty() {
            builder = builder.with_headers(headers.into_iter().collect());
        }
        if let Some(endpoint) = crate::signal_endpoint(
            settings.endpoint.as_deref(),
            ("TRACES", "v1/traces"),
            &settings.variables,
        ) {
            builder = builder.with_endpoint(endpoint);
        }
        let exporter = builder
            .build()
            .map_err(|_| OtelError::Exporter(BUILD_FAILED.to_owned()))?;
        let mut tracer = Self::with_exporter(settings, StateSpanExporter::new(exporter, observed));
        tracer.export_timeout = timeout;
        Ok(tracer)
    }

    /// The tracer on an exporter of the caller's choice (a test uses an in-memory one).
    #[must_use]
    pub fn with_exporter<E: SpanExporter + 'static>(settings: &Settings, exporter: E) -> Self {
        let mut builder = SdkTracerProvider::builder()
            .with_span_processor(BatchSpanProcessor::builder(exporter).build())
            .with_resource(resource(
                settings.service_name.as_deref(),
                &settings.version,
                &settings.variables,
            ));
        if let Some(sampler) = chosen(settings) {
            builder = builder.with_sampler(sampler);
        }
        Self::from_provider(builder.build(), settings)
    }

    /// The tracer on a provider that exports each span as it ends, on the thread that ends it, with no queue. For a
    /// caller whose exporter is cheap and local (standard output, memory) and that reads or ships the spans without a
    /// shutdown; an exporter that sends over a network belongs in [`Self::with_exporter`].
    ///
    /// # Examples
    ///
    /// ```
    /// use opentelemetry_sdk::trace::InMemorySpanExporter;
    /// use semaffore_otel::{OtelTracer, Settings, Variables};
    ///
    /// let settings = Settings {
    ///     endpoint: None,
    ///     service_name: None,
    ///     sampler: None,
    ///     skip_paths: Vec::new(),
    ///     trusted_caller: false,
    ///     version: "test".to_owned(),
    ///     ca_pem: None,
    ///     variables: Variables::default(),
    /// };
    /// let _tracer = OtelTracer::with_simple_exporter(&settings, InMemorySpanExporter::default());
    /// ```
    #[must_use]
    pub fn with_simple_exporter<E: SpanExporter + 'static>(
        settings: &Settings,
        exporter: E,
    ) -> Self {
        let mut builder = SdkTracerProvider::builder()
            .with_simple_exporter(exporter)
            .with_resource(resource(
                settings.service_name.as_deref(),
                &settings.version,
                &settings.variables,
            ));
        if let Some(sampler) = chosen(settings) {
            builder = builder.with_sampler(sampler);
        }
        Self::from_provider(builder.build(), settings)
    }

    fn from_provider(provider: SdkTracerProvider, settings: &Settings) -> Self {
        use opentelemetry::trace::TracerProvider as _;
        Self {
            tracer: provider.tracer(SCOPE),
            server_tracer: provider.tracer(SERVER_SCOPE),
            provider,
            propagator: build_propagator(settings.variables.get("OTEL_PROPAGATORS")),
            export_timeout: crate::DEFAULT_EXPORT_TIMEOUT,
            trusted: settings.trusted_caller,
            skip: SkipPaths::new(&settings.skip_paths),
            http_duration: None,
            clock: Arc::new(Monotonic::start()),
        }
    }

    /// Record `http.server.request.duration` histograms onto `provider` under the server middleware scope.
    ///
    /// # Examples
    ///
    /// ```
    /// use opentelemetry_sdk::metrics::SdkMeterProvider;
    /// use opentelemetry_sdk::trace::InMemorySpanExporter;
    /// use semaffore_otel::{OtelTracer, Settings, Variables};
    ///
    /// let settings = Settings {
    ///     endpoint: None,
    ///     service_name: None,
    ///     sampler: None,
    ///     skip_paths: Vec::new(),
    ///     trusted_caller: false,
    ///     version: "test".to_owned(),
    ///     ca_pem: None,
    ///     variables: Variables::default(),
    /// };
    /// let meters = SdkMeterProvider::default();
    /// let _tracer = OtelTracer::with_simple_exporter(&settings, InMemorySpanExporter::default())
    ///     .with_meter_provider(&meters);
    /// ```
    #[must_use]
    pub fn with_meter_provider(mut self, provider: &SdkMeterProvider) -> Self {
        let histogram = provider
            .meter(SERVER_SCOPE)
            .f64_histogram("http.server.request.duration")
            .with_unit("s")
            .with_description("Duration of HTTP server requests.")
            .with_boundaries(HTTP_DURATION_BOUNDARIES.to_vec())
            .build();
        self.http_duration = Some(histogram);
        self
    }

    /// Override the monotonic clock used to measure HTTP server request durations: for a caller that keeps one time
    /// source for its whole process, or that drives time itself.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use opentelemetry_sdk::trace::InMemorySpanExporter;
    /// use semaffore_core::Monotonic;
    /// use semaffore_otel::{OtelTracer, Settings, Variables};
    ///
    /// let settings = Settings {
    ///     endpoint: None,
    ///     service_name: None,
    ///     sampler: None,
    ///     skip_paths: Vec::new(),
    ///     trusted_caller: false,
    ///     version: "test".to_owned(),
    ///     ca_pem: None,
    ///     variables: Variables::default(),
    /// };
    /// let _tracer = OtelTracer::with_simple_exporter(&settings, InMemorySpanExporter::default())
    ///     .with_clock(Arc::new(Monotonic::start()));
    /// ```
    #[must_use]
    pub fn with_clock(mut self, clock: Arc<dyn Elapsed>) -> Self {
        self.clock = clock;
        self
    }

    /// The export timeout configured on the tracer's OTLP client and exporter, from the `OTEL_EXPORTER_OTLP_*TIMEOUT`
    /// variables. A caller reads it to give [`Self::shutdown`] a bound that lets one last export end.
    ///
    /// ```
    /// use opentelemetry_sdk::trace::InMemorySpanExporter;
    /// use semaffore_otel::{DEFAULT_EXPORT_TIMEOUT, OtelTracer, Settings, Variables};
    ///
    /// let settings = Settings {
    ///     endpoint: None,
    ///     service_name: None,
    ///     sampler: None,
    ///     skip_paths: Vec::new(),
    ///     trusted_caller: false,
    ///     version: "test".to_owned(),
    ///     ca_pem: None,
    ///     variables: Variables::default(),
    /// };
    /// let tracer = OtelTracer::with_simple_exporter(&settings, InMemorySpanExporter::default());
    /// assert_eq!(tracer.export_timeout(), DEFAULT_EXPORT_TIMEOUT);
    /// ```
    #[must_use]
    pub const fn export_timeout(&self) -> Duration {
        self.export_timeout
    }

    /// Flush the spans that are queued and stop the exporter, within `bound`. Blocking: call it off the runtime, on a
    /// fresh bound, after the listeners drained.
    ///
    /// # Errors
    /// [`ShutdownError::Provider`]: the flush ran out of time, or the exporter failed.
    pub fn shutdown(&self, bound: Duration) -> Result<(), ShutdownError> {
        self.provider
            .shutdown_with_timeout(bound)
            .map_err(|error| ShutdownError::Provider(error.to_string()))
    }
}

struct ServerMetric {
    histogram: Histogram<f64>,
    clock: Arc<dyn Elapsed>,
    started: Duration,
    method: &'static str,
    route: Option<&'static str>,
    http_version: &'static str,
    tls: bool,
}

impl ServerMetric {
    fn record(self, status: Option<u16>) {
        let elapsed = self
            .clock
            .elapsed()
            .saturating_sub(self.started)
            .as_secs_f64();
        let mut attrs = [
            KeyValue::new("http.request.method", self.method),
            KeyValue::new("url.scheme", scheme(self.tls)),
            KeyValue::new("network.protocol.name", "http"),
            KeyValue::new("network.protocol.version", self.http_version),
            KeyValue::new("http.route", ""),
            KeyValue::new("http.response.status_code", 0_i64),
        ];
        let mut len = 4_usize;
        if let Some(route) = self.route
            && let Some(slot) = attrs.get_mut(len)
        {
            *slot = KeyValue::new("http.route", route);
            len = len.saturating_add(1);
        }
        if let Some(code) = status
            && let Some(slot) = attrs.get_mut(len)
        {
            *slot = KeyValue::new("http.response.status_code", i64::from(code));
            len = len.saturating_add(1);
        }
        self.histogram
            .record(elapsed, attrs.get(..len).unwrap_or(&attrs));
    }
}

fn span_link_of(cx: &Context) -> Option<SpanLink> {
    let sc = cx.span().span_context().clone();
    if !sc.is_valid() {
        return None;
    }
    SpanLink::new(
        sc.trace_id().to_bytes(),
        sc.span_id().to_bytes(),
        sc.trace_flags().to_u8(),
    )
}

struct OtelSpan {
    tracer: SdkTracer,
    cx: Context,
    ended: bool,
    server_metric: Option<ServerMetric>,
}

impl OtelSpan {
    fn boxed(
        tracer: &SdkTracer,
        span: opentelemetry_sdk::trace::Span,
        server_metric: Option<ServerMetric>,
    ) -> Box<dyn Span> {
        Box::new(Self {
            tracer: tracer.clone(),
            cx: Context::new().with_span(span),
            ended: false,
            server_metric,
        })
    }
}

/// The context that children start from.
struct OtelParent {
    tracer: SdkTracer,
    cx: Context,
}

impl Parent for OtelParent {
    fn child(&self, name: &str, kind: semaffore_core::SpanKind) -> Box<dyn Span> {
        let builder = self
            .tracer
            .span_builder(name.to_owned())
            .with_kind(match kind {
                semaffore_core::SpanKind::Internal => SpanKind::Internal,
                semaffore_core::SpanKind::Client => SpanKind::Client,
            });
        let span = self.tracer.build_with_context(builder, &self.cx);
        OtelSpan::boxed(&self.tracer, span, None)
    }

    fn link(&self) -> Option<SpanLink> {
        span_link_of(&self.cx)
    }
}

fn value_of(value: Attr) -> Value {
    match value {
        Attr::Str(text) => Value::from(text),
        Attr::Int(number) => Value::from(number),
        Attr::Bool(flag) => Value::from(flag),
        Attr::Strs(list) => Value::Array(Array::String(
            list.into_iter().map(StringValue::from).collect(),
        )),
        Attr::Float(bits) => Value::from(f64::from_bits(bits)),
    }
}

impl Span for OtelSpan {
    fn finish(&mut self, end: SpanEnd) {
        if self.ended {
            return;
        }
        self.ended = true;
        if let Some(metric) = self.server_metric.take() {
            metric.record(end.status);
        }
        let span = self.cx.span();
        for (key, bytes) in [
            ("http.request.body.size", end.request_body),
            ("http.response.body.size", end.response_body),
        ] {
            if bytes > 0 {
                span.set_attribute(KeyValue::new(key, i64::try_from(bytes).unwrap_or(i64::MAX)));
            }
        }
        if let Some(status) = end.status {
            span.set_attribute(KeyValue::new(
                "http.response.status_code",
                i64::from(status),
            ));
            // a 5xx is an error, a 4xx is not; a code outside 100..=599 is invalid (Go `spanStatus`)
            if status >= 500 || !(100..600).contains(&status) {
                span.set_status(Status::error(if (100..600).contains(&status) {
                    String::new()
                } else {
                    format!("Invalid HTTP status code {status}")
                }));
            }
        } else if end.failed {
            span.set_status(Status::error(String::new()));
        }
        span.end();
    }

    fn trace(&self) -> Trace {
        Trace::on(Arc::new(OtelParent {
            tracer: self.tracer.clone(),
            cx: self.cx.clone(),
        }))
    }

    fn is_recording(&self) -> bool {
        self.cx.span().is_recording()
    }

    fn set(&mut self, key: &'static str, value: Attr) {
        // a sampler that dropped the trace records nothing (Go guards with `IsRecording`)
        if self.cx.span().is_recording() {
            self.cx
                .span()
                .set_attribute(KeyValue::new(key, value_of(value)));
        }
    }

    fn set_named(&mut self, key: &str, value: Attr) {
        if self.cx.span().is_recording() {
            self.cx
                .span()
                .set_attribute(KeyValue::new(key.to_owned(), value_of(value)));
        }
    }

    fn fail(&mut self, description: &str) {
        if self.cx.span().is_recording() {
            self.cx
                .span()
                .set_status(Status::error(description.to_owned()));
        }
    }

    fn ok(&mut self) {
        self.cx.span().set_status(Status::Ok);
    }

    fn link(&self) -> Option<SpanLink> {
        span_link_of(&self.cx)
    }

    fn record_exception(&mut self, exception_type: &str, message: &str) {
        if !self.cx.span().is_recording() {
            return;
        }
        self.cx.span().add_event(
            "exception",
            vec![
                KeyValue::new("exception.type", exception_type.to_owned()),
                KeyValue::new("exception.message", message.to_owned()),
            ],
        );
    }
}

impl Drop for OtelSpan {
    fn drop(&mut self) {
        self.finish(SpanEnd::default());
    }
}

/// The name of a method of HTTP, fixed in the binary so that naming it copies nothing.
fn standard_method(method: &str) -> Option<&'static str> {
    [
        "CONNECT", "DELETE", "GET", "HEAD", "OPTIONS", "PATCH", "POST", "PUT", "TRACE",
    ]
    .into_iter()
    .find(|known| *known == method)
}

fn method_attributes(method: &str, known: Option<&'static str>, attrs: &mut Vec<KeyValue>) {
    if method.is_empty() {
        attrs.push(KeyValue::new("http.request.method", "_OTHER"));
        return;
    }
    attrs.push(KeyValue::new(
        "http.request.method",
        known.unwrap_or("_OTHER"),
    ));
    if standard_method(method).is_none() {
        attrs.push(KeyValue::new(
            "http.request.method_original",
            method.to_owned(),
        ));
    }
}

/// The host name and the port of a `Host` header; a bracketed IPv6 address loses its brackets (`[::1]:8080` gives
/// `::1` and 8080), as `otelhttp` splits it with `net.SplitHostPort`.
fn host_port(host: &str) -> (String, Option<i64>) {
    if let Some(rest) = host.strip_prefix('[') {
        return match rest.split_once(']') {
            Some((address, "")) => (address.to_owned(), None),
            Some((address, after)) => match after.strip_prefix(':').map(str::parse::<u16>) {
                Some(Ok(port)) => (address.to_owned(), Some(i64::from(port))),
                _ => (address.to_owned(), None),
            },
            None => (host.to_owned(), None),
        };
    }
    match host.rsplit_once(':') {
        // more than one colon without brackets is a bare IPv6 address: no port
        Some((name, port)) if !name.contains(':') => port.parse::<u16>().map_or_else(
            |_| (host.to_owned(), None),
            |p| (name.to_owned(), Some(i64::from(p))),
        ),
        _ => (host.to_owned(), None),
    }
}

/// The `url.scheme` of a request.
const fn scheme(tls: bool) -> &'static str {
    if tls { "https" } else { "http" }
}

fn server_attributes(start: &ServerStart<'_>, known: Option<&'static str>) -> Vec<KeyValue> {
    let mut attrs = Vec::with_capacity(14);
    let (host, port) = host_port(start.host);
    attrs.push(KeyValue::new("server.address", host));
    attrs.push(KeyValue::new("url.scheme", scheme(start.tls)));
    // the default port of the scheme is left out
    let default_port = if start.tls { 443 } else { 80 };
    if let Some(port) = port.filter(|p| *p > 0 && *p != default_port) {
        attrs.push(KeyValue::new("server.port", port));
    }
    method_attributes(start.method, known, &mut attrs);
    let peer: Option<SocketAddr> = start.peer;
    let peer_ip = peer.map(|p| StringValue::from(p.ip().to_string()));
    if let (Some(peer), Some(ip)) = (peer, peer_ip.clone()) {
        attrs.push(KeyValue::new("network.peer.address", ip));
        attrs.push(KeyValue::new("network.peer.port", i64::from(peer.port())));
    }
    if let Some(agent) = start.user_agent.filter(|a| !a.is_empty()) {
        attrs.push(KeyValue::new("user_agent.original", agent.to_owned()));
    }
    let client = start
        .client
        .map(|addr| StringValue::from(addr.to_owned()))
        .or(peer_ip);
    if let Some(client) = client {
        attrs.push(KeyValue::new("client.address", client));
    }
    if !start.path.is_empty() {
        attrs.push(KeyValue::new("url.path", start.path.to_owned()));
    }
    attrs.push(KeyValue::new(
        "network.protocol.version",
        start.http_version,
    ));
    if let Some(route) = start.route {
        attrs.push(KeyValue::new("http.route", route));
    }
    attrs.push(KeyValue::new(WORK, "request"));
    attrs
}

impl Tracer for OtelTracer {
    fn trusted_caller(&self) -> bool {
        self.trusted
    }

    fn skips(&self, path: &str) -> bool {
        self.skip.matches(path)
    }

    fn server(&self, start: &ServerStart<'_>) -> Box<dyn Span> {
        let known = standard_method(start.method).or_else(|| {
            let upper = start.method.to_ascii_uppercase();
            standard_method(&upper)
        });
        let name = match (known, start.route) {
            (Some(method), Some(route)) => format!("{method} {route}"),
            (Some(method), None) => method.to_owned(),
            (None, Some(route)) => format!("HTTP {route}"),
            (None, None) => "HTTP".to_owned(),
        };
        let carrier = Carrier(start.headers);
        let remote = self.propagator.extract(&carrier);
        let remote_context: SpanContext = remote.span().span_context().clone();
        let mut builder: SpanBuilder = self
            .server_tracer
            .span_builder(name)
            .with_kind(SpanKind::Server)
            .with_attributes(server_attributes(start, known));
        let parent = if self.trusted {
            remote
        } else {
            // an untrusted caller starts a new trace; its traceparent is a link, never the parent
            if remote_context.is_valid() {
                builder = builder.with_links(vec![Link::with_context(remote_context)]);
            }
            Context::new()
        };
        let span = self.server_tracer.build_with_context(builder, &parent);
        let server_metric = self.http_duration.clone().map(|histogram| ServerMetric {
            histogram,
            clock: Arc::clone(&self.clock),
            started: self.clock.elapsed(),
            method: known.unwrap_or("_OTHER"),
            route: start.route,
            http_version: start.http_version,
            tls: start.tls,
        });
        // child spans started from this request span use the relay scope (`semaphore`), matching Go
        OtelSpan::boxed(&self.tracer, span, server_metric)
    }

    fn dial(&self, name: &'static str) -> Option<Box<dyn Span>> {
        let builder = self.tracer.span_builder(name).with_kind(SpanKind::Client);
        // a new root: a dial is never the work of the request that may run now
        let span = self.tracer.build_with_context(builder, &Context::new());
        Some(OtelSpan::boxed(&self.tracer, span, None))
    }

    fn background(&self, component: Component, operation: &str) -> Box<dyn Span> {
        self.background_linked(component, operation, &[])
    }

    fn background_linked(
        &self,
        component: Component,
        operation: &str,
        links: &[SpanLink],
    ) -> Box<dyn Span> {
        let mut builder = self
            .tracer
            .span_builder(format!("{} {operation}", component.name()))
            .with_kind(SpanKind::Internal)
            .with_attributes(vec![
                KeyValue::new(WORK, "background"),
                KeyValue::new(COMPONENT, component.name()),
            ]);
        if !links.is_empty() {
            let otel_links: Vec<Link> = links
                .iter()
                .map(|link| {
                    Link::with_context(SpanContext::new(
                        TraceId::from_bytes(link.trace_id()),
                        SpanId::from_bytes(link.span_id()),
                        TraceFlags::new(link.trace_flags()),
                        false,
                        TraceState::default(),
                    ))
                })
                .collect();
            builder = builder.with_links(otel_links);
        }
        // a new root: the empty context carries no span, whatever request is running
        let span = self.tracer.build_with_context(builder, &Context::new());
        OtelSpan::boxed(&self.tracer, span, None)
    }
}
