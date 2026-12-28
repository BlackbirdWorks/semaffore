//! What `/info` says of OpenTelemetry (semaphore `OtelService.Describe`).
//!
//! The exporter, protocol and host of each signal as this relay runs them, from the environment and the bootstrap file.
//! The `OTEL_*` variables are passed in as the values the tracer was built from.

use http::header::HeaderName;
use semaffore_config::{Bootstrap, Sampler, Told, Tracing};
use semaffore_http::{OpenTelemetryInfo, SignalInfo};
use semaffore_otel::{SamplerChoice, Variables};
use std::collections::{BTreeMap, BTreeSet};
use tracing::field;
use url::Url;

const BOOTSTRAP: &str = "bootstrap";
const ENVIRONMENT: &str = "environment";
const DEFAULT: &str = "default";
const INVALID_ENDPOINT: &str = "invalid";
const SAMPLER_DEFAULT: &str = "parentbased_always_on";
const SDK_DISABLED: &str = "OTEL_SDK_DISABLED=true";
const BOTH_NONE: &str = "the exporters of the traces and of the metrics are none";
const NOT_STARTED: &str = "OpenTelemetry could not be started";
const NOT_KNOWN: &str = "not a known value";
pub(crate) const UNSUPPORTED: &str = "unsupported OpenTelemetry setting";

/// The settings of OpenTelemetry as `/info` tells them.
///
/// `traces` and `metrics` say which signal runs; one that is asked for and does not run is not described, and with
/// none of them the reason is that OpenTelemetry could not be started. The propagators follow `OTEL_PROPAGATORS` (W3C `tracecontext` and
/// `baggage` by default); the sampler is the one the tracer runs, from the file or `OTEL_TRACES_SAMPLER`. The exporter
/// is always OTLP over HTTP, which is the one this relay has, so an exporter variable that names another one is
/// described as the OTLP exporter that runs.
///
/// ```
/// use semaffore::describe::describe;
/// use semaffore_otel::Variables;
///
/// let none = Variables::default();
/// let info = describe(None, (false, false), &none);
/// assert!(!info.enabled());
/// ```
#[must_use]
pub fn describe(
    tracing: Option<&Tracing>,
    (traces, metrics): (bool, bool),
    variables: &Variables,
) -> OpenTelemetryInfo {
    let env = |name: &str| variables.get(name).map(str::to_owned);
    if !(traces || metrics) {
        let asked = semaffore_otel::enabled(tracing, variables)
            || semaffore_otel::metrics_enabled(tracing, variables);
        return OpenTelemetryInfo::off(off_reason(&env, asked));
    }
    let configured = tracing.and_then(|t| t.service_name.as_deref().filter(|n| !n.is_empty()));
    let (name, source) = service_of(configured, &env);
    let mut info = OpenTelemetryInfo::on(
        (name, source),
        semaffore_otel::propagator_fields(variables.get("OTEL_PROPAGATORS")),
    );
    let endpoint = tracing.and_then(|t| t.otlp_endpoint.as_deref().filter(|e| !e.is_empty()));
    if traces {
        let signal = signal_of(
            endpoint,
            &env,
            ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "OTEL_TRACES_EXPORTER"),
        )
        .with_sampler(sampler_of(tracing.and_then(|t| t.sampler), &env));
        info = info.with_traces(signal);
    }
    if metrics {
        info = info.with_metrics(signal_of(
            endpoint,
            &env,
            (
                "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
                "OTEL_METRICS_EXPORTER",
            ),
        ));
    }
    info
}

/// The service name and where it comes from: the file, then the environment, then the default.
fn service_of(
    configured: Option<&str>,
    env: &dyn Fn(&str) -> Option<String>,
) -> (String, &'static str) {
    if let Some(name) = configured {
        return (name.to_owned(), BOOTSTRAP);
    }
    if let Some(name) = env("OTEL_SERVICE_NAME").or_else(|| service_from_attributes(env)) {
        return (name, ENVIRONMENT);
    }
    ("semaffore".to_owned(), DEFAULT)
}

fn off_reason(env: &dyn Fn(&str) -> Option<String>, asked: bool) -> &'static str {
    if env("OTEL_SDK_DISABLED").is_some_and(|v| v.eq_ignore_ascii_case("true")) {
        SDK_DISABLED
    } else if env("OTEL_TRACES_EXPORTER").as_deref() == Some("none")
        && env("OTEL_METRICS_EXPORTER").as_deref() == Some("none")
    {
        BOTH_NONE
    } else if asked {
        // on by its settings and nothing runs: no exporter could be built (semaphore `offReason`)
        NOT_STARTED
    } else {
        "no endpoint or exporter configured"
    }
}

fn service_from_attributes(env: &dyn Fn(&str) -> Option<String>) -> Option<String> {
    let raw = env("OTEL_RESOURCE_ATTRIBUTES")?;
    semaffore_otel::parse_resource_attributes(&raw)
        .into_iter()
        .rev()
        .find_map(|(key, value)| (key == "service.name" && !value.is_empty()).then_some(value))
}

fn signal_of(
    bootstrap_endpoint: Option<&str>,
    env: &dyn Fn(&str) -> Option<String>,
    (endpoint_var, exporter_var): (&str, &str),
) -> SignalInfo {
    let mut source = if env(exporter_var).is_some() {
        ENVIRONMENT
    } else {
        DEFAULT
    };
    // the same order and the same rule as the exporter: a value that is not a URL is not used
    let usable = |value: String| value.contains("://").then_some(value);
    let raw = if let Some(endpoint) = bootstrap_endpoint.filter(|e| e.contains("://")) {
        source = BOOTSTRAP;
        endpoint.to_owned()
    } else if let Some(endpoint) = env(endpoint_var)
        .and_then(usable)
        .or_else(|| env("OTEL_EXPORTER_OTLP_ENDPOINT").and_then(usable))
    {
        source = ENVIRONMENT;
        endpoint
    } else {
        "localhost:4318".to_owned()
    };
    SignalInfo::new("otlp", "http/protobuf", source).with_endpoint(host_of(&raw))
}

/// The host and port of an endpoint, which is a URL or a host and port, as written: nothing else of it is shown.
///
/// The authority is taken from the raw text, up to the first `/`, `?` or `#`, and what follows its last `@` is shown:
/// a parser can normalise a path away, or write a host in another form. [`Url::parse`] only refuses input that does not
/// parse. [`INVALID_ENDPOINT`] also when an `@`, as written or as `%40`, follows the authority (a password with an
/// unencoded `/`, `?` or `#` ends it early, so what stands where the host should be is a piece of the user info), and
/// when the authority holds a backslash or what would be shown is not made of letters, digits and `.`, `-`, `_`, `:`,
/// `[`, `]`.
fn host_of(endpoint: &str) -> String {
    let rest = endpoint
        .split_once("://")
        .map_or(endpoint, |(_, rest)| rest);
    let (authority, after) = rest.split_at(rest.find(['/', '?', '#']).unwrap_or(rest.len()));
    let shown = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    let plain = |c: char| c.is_alphanumeric() || ".-_:[]".contains(c);
    if shown.is_empty()
        // a parser of a web URL ends the authority at a backslash
        || authority.contains('\\')
        || !shown.chars().all(plain)
        || after.contains('@')
        || after.contains("%40")
        // a scheme of no standard, so the check is the same whatever the scheme written
        || Url::parse(&format!("endpoint://{rest}")).is_err()
    {
        return INVALID_ENDPOINT.to_owned();
    }
    shown.to_owned()
}

/// The sampler that runs, where it comes from, and the setting as written when the sampler did not take it as it is.
fn sampler_of(
    configured: Option<Sampler>,
    env: &dyn Fn(&str) -> Option<String>,
) -> (String, String, String) {
    SamplerChoice::resolve(
        configured,
        env("OTEL_TRACES_SAMPLER").as_deref(),
        env("OTEL_TRACES_SAMPLER_ARG").as_deref(),
    )
    .map_or_else(
        || {
            (
                SAMPLER_DEFAULT.to_owned(),
                DEFAULT.to_owned(),
                String::new(),
            )
        },
        |choice| {
            (
                choice.name,
                choice.source.to_owned(),
                choice.configured.unwrap_or_default(),
            )
        },
    )
}

/// The `OTEL_*` variables that this relay does not support.
const UNREAD: [&str; 15] = [
    "OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_TRACES_CLIENT_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_METRICS_CLIENT_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_CLIENT_KEY",
    "OTEL_EXPORTER_OTLP_TRACES_CLIENT_KEY",
    "OTEL_EXPORTER_OTLP_METRICS_CLIENT_KEY",
    "OTEL_EXPORTER_OTLP_INSECURE",
    "OTEL_EXPORTER_OTLP_TRACES_INSECURE",
    "OTEL_EXPORTER_OTLP_METRICS_INSECURE",
    "OTEL_EXPORTER_OTLP_COMPRESSION",
    "OTEL_EXPORTER_OTLP_TRACES_COMPRESSION",
    "OTEL_EXPORTER_OTLP_METRICS_COMPRESSION",
    "OTEL_METRICS_PRODUCERS",
];

/// The protocols of the specification that this relay does not speak.
const PROTOCOLS: &[&str] = &["grpc", "http/json"];

/// The exporters that the Go SDK or the specification name and this relay does not have.
const EXPORTERS: &[&str] = &["console", "logging", "prometheus", "zipkin", "jaeger"];

/// The protocol and exporter kind variables, each with the values that this relay supports and the other values that
/// are told in the warning.
const KINDS: [(&str, &[&str], &[&str]); 5] = [
    ("OTEL_EXPORTER_OTLP_PROTOCOL", &["http/protobuf"], PROTOCOLS),
    (
        "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
        &["http/protobuf"],
        PROTOCOLS,
    ),
    (
        "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL",
        &["http/protobuf"],
        PROTOCOLS,
    ),
    ("OTEL_TRACES_EXPORTER", &["otlp", "none"], EXPORTERS),
    ("OTEL_METRICS_EXPORTER", &["otlp", "none"], EXPORTERS),
];

/// One `warn` line for each variable or value of the environment that this relay does not support.
///
/// A line names the variable. The value is told only for a protocol and an exporter kind, and only when it is one of a
/// fixed list of known words: anything else is `not a known value`, so that an endpoint or a credential put there by
/// mistake is not logged.
///
/// ```
/// use semaffore::describe::warn_unsupported;
///
/// warn_unsupported(None, &semaffore_otel::Variables::default());
/// ```
pub fn warn_unsupported(tracing: Option<&Tracing>, variables: &Variables) {
    for (name, value) in unsupported(tracing, variables) {
        if let Some(value) = value {
            tracing::warn!(variable = name, value = value, "{UNSUPPORTED}");
        } else {
            tracing::warn!(variable = name, "{UNSUPPORTED}");
        }
    }
}

/// The variables behind [`warn_unsupported`], each with the known word of its value where one is told. `semaffore
/// check` tells the same names.
pub(crate) fn unsupported(
    tracing: Option<&Tracing>,
    variables: &Variables,
) -> Vec<(&'static str, Option<&'static str>)> {
    let mut found = Vec::new();
    for (name, supported, told) in KINDS {
        if let Some(value) = variables.get(name).filter(|v| !supported.contains(v)) {
            let known = told.iter().find(|known| **known == value).copied();
            found.push((name, Some(known.unwrap_or(NOT_KNOWN))));
        }
    }
    let mut names: Vec<&'static str> = UNREAD
        .into_iter()
        .filter(|name| {
            // `false` and `none` ask for what this relay does anyway
            variables.get(name).is_some_and(|value| {
                !(name.ends_with("INSECURE") && value.eq_ignore_ascii_case("false")
                    || (name.ends_with("COMPRESSION") || name.ends_with("PRODUCERS"))
                        && value == "none")
            })
        })
        .collect();
    // the sampler of the file wins, so its variable is not read then
    let unknown_sampler = tracing.and_then(|t| t.sampler).is_none()
        && SamplerChoice::resolve(None, variables.get("OTEL_TRACES_SAMPLER"), Some("1"))
            .is_some_and(|choice| choice.configured.is_some());
    if unknown_sampler {
        names.push("OTEL_TRACES_SAMPLER");
    }
    // a known ratio sampler that does not take the argument runs with the ratio 1
    let sampler = |argument| {
        SamplerChoice::resolve(
            tracing.and_then(|t| t.sampler),
            variables.get("OTEL_TRACES_SAMPLER"),
            argument,
        )
        .is_some_and(|choice| choice.configured.is_some())
    };
    if !sampler(None) && sampler(variables.get("OTEL_TRACES_SAMPLER_ARG")) {
        names.push("OTEL_TRACES_SAMPLER_ARG");
    }
    if variables
        .get("OTEL_PROPAGATORS")
        .is_some_and(|spec| !semaffore_otel::supported_propagators(spec))
    {
        names.push("OTEL_PROPAGATORS");
    }
    for name in names {
        found.push((name, None));
    }
    found
}

/// The line at the start that says whether OpenTelemetry is on and how, and a warning when tracing was asked for but no
/// span can leave (semaphore `OtelService.LogStart`).
///
/// `info` is what `/info` says, so the two agree. Of the OTLP headers only the names are told, never a value. The
/// attribute names are those of semaphore; a list is told as its debug text.
///
/// ```
/// use semaffore::describe::{describe, log_start};
/// use semaffore_otel::Variables;
///
/// let none = Variables::default();
/// log_start(&describe(None, (false, false), &none), None, &none);
/// ```
pub fn log_start(info: &OpenTelemetryInfo, tracing: Option<&Tracing>, variables: &Variables) {
    let on = info.enabled();
    let traces = info.traces();
    let metrics = info.metrics();
    let (names, left_out) = header_names(
        variables,
        [traces.map(|_| "TRACES"), metrics.map(|_| "METRICS")],
    );
    tracing::info!(
        enabled = on,
        reason = (!on).then(|| info.reason()),
        service_name = on.then(|| info.service_name()),
        service_name_source = on.then(|| info.service_name_source()),
        propagators = on.then(|| field::debug(info.propagators())),
        traces = (on && traces.is_none()).then_some("off"),
        traces.exporter = traces.map(SignalInfo::exporter),
        traces.protocol = traces.map(SignalInfo::protocol),
        traces.endpoint = traces.map(SignalInfo::endpoint),
        traces.source = traces.map(SignalInfo::source),
        traces.sampler = traces.map(SignalInfo::sampler),
        traces.sampler_source = traces.map(SignalInfo::sampler_source),
        traces.sampler_configured = traces
            .map(SignalInfo::sampler_configured)
            .filter(|written| !written.is_empty()),
        metrics = (on && metrics.is_none()).then_some("off"),
        metrics.exporter = metrics.map(SignalInfo::exporter),
        metrics.protocol = metrics.map(SignalInfo::protocol),
        metrics.endpoint = metrics.map(SignalInfo::endpoint),
        metrics.source = metrics.map(SignalInfo::source),
        trusted_caller = tracing.is_some_and(|t| t.trusted_caller),
        otlp_header_names = (on && !names.is_empty()).then(|| field::debug(&names)),
        otlp_header_names_left_out = (on && left_out > 0).then_some(left_out),
        "OpenTelemetry"
    );
    if let Some(reason) = nothing_leaves(info, tracing, variables) {
        tracing::warn!(reason = %reason, "tracing is configured but no span can leave the relay");
    }
}

/// The names of the OTLP headers that the exporters of the signals that are on send, sorted, and how many entries are
/// not told. The values carry credentials and are dropped here.
///
/// What stands before the first `=` can be a credential too: a padded token written without a name, or the piece of a
/// value after a comma. So a name is told only when it is a header name and its entry has a value that is more than
/// padding, and one that looks like a secret is told by its place ([`Told::header`]). semaphore tells every name, and reads the variable of the traces and the general one whatever signal is on;
/// this is stricter about names and follows what is sent.
fn header_names(variables: &Variables, signals: [Option<&str>; 2]) -> (Vec<String>, usize) {
    let mut all = BTreeSet::new();
    let mut names = BTreeMap::new();
    for signal in signals.into_iter().flatten() {
        // as the exporter: the variable of the signal wins over the general one
        for (name, value) in semaffore_otel::export_headers(signal, variables) {
            if HeaderName::from_bytes(name.as_bytes()).is_ok()
                && !value.is_empty()
                && !value.starts_with('=')
            {
                let position = semaffore_otel::header_position(signal, variables, &name);
                names.insert(
                    name.clone(),
                    Told::header(&name, position.into()).to_string(),
                );
            }
            all.insert(name);
        }
    }
    let left_out = all.len().saturating_sub(names.len());
    let mut shown: Vec<String> = names.into_values().collect();
    shown.sort_unstable();
    (shown, left_out)
}

/// Why no span can leave although tracing was asked for (Go `nothingLeaves`).
fn nothing_leaves(
    info: &OpenTelemetryInfo,
    tracing: Option<&Tracing>,
    variables: &Variables,
) -> Option<String> {
    if info.enabled() {
        // the parent-based samplers still keep the trace of a sampled parent
        let sampler = info.traces()?.sampler();
        return matches!(sampler, "always_off" | "traceidratio(0)")
            .then(|| format!("the sampler {sampler} keeps no trace"));
    }
    let asked = tracing
        .and_then(|t| t.otlp_endpoint.as_deref())
        .is_some_and(|endpoint| !endpoint.is_empty())
        || variables.get("OTEL_EXPORTER_OTLP_ENDPOINT").is_some()
        || variables
            .get("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
            .is_some();
    let switched_off = info.reason() == SDK_DISABLED || info.reason() == BOTH_NONE;
    (asked && switched_off).then(|| {
        format!(
            "an endpoint is set but {}: no span is exported",
            info.reason()
        )
    })
}

/// [`describe`] for the bootstrap file, with the signals that are on and the variables the tracer was built from.
#[must_use]
pub fn of_bootstrap(bootstrap: &Bootstrap, variables: &Variables) -> OpenTelemetryInfo {
    let tracing = bootstrap.observability.tracing.as_ref();
    describe(
        tracing,
        (
            semaffore_otel::enabled(tracing, variables),
            semaffore_otel::metrics_enabled(tracing, variables),
        ),
        variables,
    )
}
