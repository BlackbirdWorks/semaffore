//! The `observability` block: logging, metrics and tracing.

use serde::Deserialize;

use crate::error::ConfigError;
use crate::spanattr::{check_bootstrap_header, check_header_name};

/// Log level.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LogLevel {
    /// Debug.
    Debug,
    /// Info (default).
    #[serde(alias = "")]
    Info,
    /// Warn.
    Warn,
    /// Error.
    Error,
}

/// Log format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum LogFormat {
    /// JSON (default).
    #[serde(alias = "")]
    Json,
    /// Text.
    Text,
}

/// The `logging` block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Logging {
    /// Level.
    pub level: Option<LogLevel>,
    /// Format.
    pub format: Option<LogFormat>,
}

/// The `metrics` block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Metrics {
    /// On (default true).
    pub enabled: Option<bool>,
    /// Also the legacy `gofeatureflag_` names.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub legacy_names: bool,
    /// Per-flag labels.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub per_flag_labels: bool,
    /// Per-segment labels.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub per_segment_labels: bool,
    /// Bound of segment labels.
    #[serde(default, deserialize_with = "crate::rules::truncating_opt_i32")]
    pub max_segment_labels: Option<i32>,
}

/// Span attribute lists.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct SpanAttributes {
    /// Request headers to record.
    #[serde(default)]
    pub request_headers: Vec<String>,
    /// Flag metadata keys to record.
    #[serde(default)]
    pub flag_metadata: Vec<String>,
    /// Headers never recorded.
    #[serde(default)]
    pub refused_headers: Vec<String>,
}

/// OpenTelemetry sampler.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Sampler {
    /// Always on.
    #[serde(alias = "")]
    AlwaysOn,
    /// Always off.
    AlwaysOff,
    /// By trace id ratio.
    Traceidratio,
    /// Parent based, on.
    ParentbasedAlwaysOn,
    /// Parent based, off.
    ParentbasedAlwaysOff,
    /// Parent based, ratio.
    ParentbasedTraceidratio,
}

/// The `tracing` block.
#[derive(Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Tracing {
    /// OTLP endpoint.
    pub otlp_endpoint: Option<String>,
    /// Service name.
    #[serde(default, deserialize_with = "crate::rules::strict_opt_string")]
    pub service_name: Option<String>,
    /// Sampler.
    pub sampler: Option<Sampler>,
    /// Paths that start no span.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub skip_paths: Vec<String>,
    /// Span attributes.
    pub span_attributes: Option<SpanAttributes>,
    /// Trust the trace context of the caller.
    #[serde(default, deserialize_with = "crate::rules::null_default")]
    pub trusted_caller: bool,
}

/// The endpoint can carry user information, so only that it is set is shown.
impl std::fmt::Debug for Tracing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            otlp_endpoint,
            service_name,
            sampler,
            skip_paths,
            span_attributes,
            trusted_caller,
        } = self;
        f.debug_struct("Tracing")
            .field(
                "otlp_endpoint",
                &otlp_endpoint.as_ref().map(|_| "<redacted>"),
            )
            .field("service_name", service_name)
            .field("sampler", sampler)
            .field("skip_paths", skip_paths)
            .field("span_attributes", span_attributes)
            .field("trusted_caller", trusted_caller)
            .finish()
    }
}

impl Tracing {
    // Go `validator.observability`: skipPaths entries start with `/`; `otlpEndpoint` is an `http` or `https` URL with a
    // host, no user name or password (the text of the error never quotes it).
    // the faults of each of its three settings
    pub(super) fn faults(&self) -> [Vec<ConfigError>; 3] {
        let mut paths = Vec::new();
        let mut endpoint_faults = Vec::new();
        for (index, entry) in self.skip_paths.iter().enumerate() {
            if !entry.starts_with('/') {
                paths.push(ConfigError::invalid(
                    format!("observability.tracing.skipPaths[{index}]"),
                    "expected a path that starts with /, an entry ending in * is a prefix",
                ));
            }
        }
        if let Some(endpoint) = self.otlp_endpoint.as_deref().filter(|e| !e.is_empty())
            && let Some(reason) = otlp_endpoint_problem(endpoint)
        {
            endpoint_faults.push(ConfigError::invalid(
                "observability.tracing.otlpEndpoint",
                reason,
            ));
        }
        let attributes = match self.span_attributes.as_ref().map(SpanAttributes::validate) {
            None | Some(Ok(())) => Vec::new(),
            Some(Err(ConfigError::Many(many))) => many,
            Some(Err(one)) => vec![one],
        };
        [paths, endpoint_faults, attributes]
    }
}

impl SpanAttributes {
    // Go `spanAttributesRule`: a refused name is a header name, an entry can go on a span; every bad entry is told.
    fn validate(&self) -> Result<(), ConfigError> {
        let invalid = |list: &str, index: usize, reason: String| {
            ConfigError::invalid(
                format!("observability.tracing.spanAttributes.{list}[{index}]"),
                reason,
            )
        };
        let mut errs = Vec::new();
        for (index, name) in self.refused_headers.iter().enumerate() {
            if let Err(err) = check_header_name(name) {
                errs.push(invalid("refusedHeaders", index, err.to_string()));
            }
        }
        for (index, name) in self.request_headers.iter().enumerate() {
            if let Err(err) = check_bootstrap_header(name, &self.refused_headers) {
                errs.push(invalid("requestHeaders", index, err.to_string()));
            }
        }
        for (index, key) in self.flag_metadata.iter().enumerate() {
            if key.is_empty() {
                errs.push(invalid(
                    "flagMetadata",
                    index,
                    "empty metadata key".to_owned(),
                ));
            }
        }
        ConfigError::collect(errs)
    }
}

/// The `endpoint` rule of semaphore (`pkgs/validate`): a URL (it has `://`) is an http or https URL with a host and no
/// user name or password; anything else is a `host:port` without credentials, the port written in plain digits.
fn otlp_endpoint_problem(endpoint: &str) -> Option<&'static str> {
    if endpoint.contains("://") {
        return if valid_otlp_url(endpoint) {
            None
        } else {
            Some("expected an http or https URL with a host and no user name or password")
        };
    }
    if endpoint.contains('@') {
        return Some("credentials in the address are not allowed");
    }
    let plain_port = |port: &str| {
        !port.is_empty()
            && port.bytes().all(|b| b.is_ascii_digit())
            && (port == "0" || !port.starts_with('0'))
            && port.parse::<u16>().is_ok_and(|p| p > 0)
    };
    match endpoint.rsplit_once(':') {
        Some((host, port))
            if !host.is_empty()
                && plain_port(port)
                && (host.starts_with('[') && host.ends_with(']')
                    || !host.contains([':', '[', ']'])) =>
        {
            None
        }
        _ => Some("expected host:port"),
    }
}

fn valid_otlp_url(endpoint: &str) -> bool {
    let Some(rest) = endpoint
        .strip_prefix("http://")
        .or_else(|| endpoint.strip_prefix("https://"))
    else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    let port_ok = |port: &str| port.parse::<u16>().is_ok_and(|p| p > 0);
    let host_ok = match authority.rsplit_once(':') {
        Some((host, port)) if !authority.ends_with(']') => !host.is_empty() && port_ok(port),
        _ => !authority.is_empty(),
    };
    host_ok
        && !authority.contains('@')
        && !authority.contains(char::is_whitespace)
        && !rest.contains(char::is_whitespace)
}

/// The `observability` block.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct Observability {
    /// Logging.
    pub logging: Option<Logging>,
    /// Metrics.
    pub metrics: Option<Metrics>,
    /// Tracing.
    pub tracing: Option<Tracing>,
}
