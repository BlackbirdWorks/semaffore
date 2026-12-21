//! What `/info` says of OpenTelemetry (semaphore `OtelService.Describe`).
//!
//! The exporter, protocol and host of each signal as the environment and the bootstrap file give them. The environment
//! is passed in as a lookup.

use semaffore_config::{Bootstrap, Sampler, Tracing};
use semaffore_http::otel_info::{OpenTelemetryInfo, SignalInfo};

const BOOTSTRAP: &str = "bootstrap";
const ENVIRONMENT: &str = "environment";
const DEFAULT: &str = "default";
const SAMPLER_DEFAULT: &str = "parentbased_always_on";

/// The settings of OpenTelemetry as `/info` tells them.
///
/// `traces` and `metrics` say which signal is on. This relay sends `traceparent` and `tracestate` and reads the sampler
/// from the file only, so that is what is described.
pub fn describe(
    tracing: Option<&Tracing>,
    (traces, metrics): (bool, bool),
    getenv: &dyn Fn(&str) -> Option<String>,
) -> OpenTelemetryInfo {
    let env = |name: &str| getenv(name).filter(|value| !value.is_empty());
    let mut info = OpenTelemetryInfo {
        enabled: traces || metrics,
        ..OpenTelemetryInfo::default()
    };
    if !info.enabled {
        off_reason(&env).clone_into(&mut info.reason);
        return info;
    }
    let configured = tracing.and_then(|t| t.service_name.as_deref().filter(|n| !n.is_empty()));
    let (name, source) = service_of(configured, &env);
    info.service_name = name;
    source.clone_into(&mut info.service_name_source);
    info.propagators = vec!["traceparent".to_owned(), "tracestate".to_owned()];
    let endpoint = tracing.and_then(|t| t.otlp_endpoint.as_deref().filter(|e| !e.is_empty()));
    if traces {
        let mut signal = signal_of(
            endpoint,
            &env,
            ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "OTEL_TRACES_EXPORTER"),
            "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
        );
        (signal.sampler, signal.sampler_source) = sampler_of(tracing.and_then(|t| t.sampler), &env);
        info.traces = Some(signal);
    }
    if metrics {
        info.metrics = Some(signal_of(
            endpoint,
            &env,
            (
                "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
                "OTEL_METRICS_EXPORTER",
            ),
            "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL",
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

fn off_reason(env: &dyn Fn(&str) -> Option<String>) -> &'static str {
    if env("OTEL_SDK_DISABLED").is_some_and(|v| v.eq_ignore_ascii_case("true")) {
        "OTEL_SDK_DISABLED=true"
    } else if env("OTEL_TRACES_EXPORTER").as_deref() == Some("none")
        && env("OTEL_METRICS_EXPORTER").as_deref() == Some("none")
    {
        "the exporters of the traces and of the metrics are none"
    } else {
        "no endpoint or exporter configured"
    }
}

fn service_from_attributes(env: &dyn Fn(&str) -> Option<String>) -> Option<String> {
    env("OTEL_RESOURCE_ATTRIBUTES")?
        .split(',')
        .find_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            (key.trim() == "service.name" && !value.trim().is_empty())
                .then(|| value.trim().to_owned())
        })
}

fn signal_of(
    bootstrap_endpoint: Option<&str>,
    env: &dyn Fn(&str) -> Option<String>,
    (endpoint_var, exporter_var): (&str, &str),
    protocol_var: &str,
) -> SignalInfo {
    let mut out = SignalInfo {
        source: DEFAULT.to_owned(),
        ..SignalInfo::default()
    };
    match env(exporter_var) {
        Some(exporter) => {
            out.exporter = exporter;
            ENVIRONMENT.clone_into(&mut out.source);
        }
        None => "otlp".clone_into(&mut out.exporter),
    }
    if out.exporter != "otlp" {
        return out;
    }
    out.protocol = env(protocol_var)
        .or_else(|| env("OTEL_EXPORTER_OTLP_PROTOCOL"))
        .unwrap_or_else(|| "http/protobuf".to_owned());
    let raw = if let Some(endpoint) = bootstrap_endpoint {
        BOOTSTRAP.clone_into(&mut out.source);
        endpoint.to_owned()
    } else if let Some(endpoint) = env(endpoint_var).or_else(|| env("OTEL_EXPORTER_OTLP_ENDPOINT"))
    {
        ENVIRONMENT.clone_into(&mut out.source);
        endpoint
    } else if out.protocol == "grpc" {
        "localhost:4317".to_owned()
    } else {
        "localhost:4318".to_owned()
    };
    out.endpoint = host_of(&raw);
    out
}

/// The host and port of an endpoint, which is a URL or a host and port: nothing else of it is shown.
fn host_of(endpoint: &str) -> String {
    let rest = endpoint
        .split_once("://")
        .map_or(endpoint, |(_, rest)| rest);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    // a user name and a password are not part of the host
    authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host)
        .to_owned()
}

fn sampler_of(
    configured: Option<Sampler>,
    env: &dyn Fn(&str) -> Option<String>,
) -> (String, String) {
    let Some(kind) = configured else {
        return (SAMPLER_DEFAULT.to_owned(), DEFAULT.to_owned());
    };
    let ratio = || {
        env("OTEL_TRACES_SAMPLER_ARG")
            .and_then(|arg| arg.trim().parse::<f64>().ok())
            .filter(|r| (0.0..=1.0).contains(r))
            .unwrap_or(1.0)
    };
    let name = match kind {
        Sampler::AlwaysOn => "always_on".to_owned(),
        Sampler::AlwaysOff => "always_off".to_owned(),
        Sampler::Traceidratio => format!("traceidratio({})", ratio()),
        Sampler::ParentbasedAlwaysOn => SAMPLER_DEFAULT.to_owned(),
        Sampler::ParentbasedAlwaysOff => "parentbased_always_off".to_owned(),
        Sampler::ParentbasedTraceidratio => format!("parentbased_traceidratio({})", ratio()),
    };
    (name, BOOTSTRAP.to_owned())
}

/// [`describe`] for the bootstrap file, with the signals that are on and the environment of the process.
#[must_use]
pub fn of_bootstrap(bootstrap: &Bootstrap) -> OpenTelemetryInfo {
    let tracing = bootstrap.observability.tracing.as_ref();
    describe(
        tracing,
        (
            semaffore_otel::enabled(tracing),
            semaffore_otel::metrics_enabled(tracing),
        ),
        &|name| std::env::var(name).ok(),
    )
}
