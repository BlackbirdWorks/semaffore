//! The `OTEL_*` variables that set up the tracer, the endpoint and `/info`, read once by the binary and handed in, so
//! the tracer and `/info` work from the same values.

use std::collections::BTreeMap;

use semaffore_core::{redact_in_panics, redact_url_password_in_panics};

/// The values of exporter headers carry the credentials of a collector: no panic message may hold one, whole or
/// without its scheme (`Bearer <token>`).
fn redact_headers(raw: &str) {
    redact_in_panics(raw);
    for value in crate::parse_headers(raw).into_values() {
        redact_in_panics(&value);
        if let Some((_, token)) = value.split_once(' ') {
            redact_in_panics(token.trim());
        }
    }
}

/// The variables [`Variables::read`] asks for.
pub const NAMES: [&str; 36] = [
    "OTEL_SDK_DISABLED",
    "OTEL_SERVICE_NAME",
    "OTEL_RESOURCE_ATTRIBUTES",
    "OTEL_PROPAGATORS",
    "OTEL_TRACES_EXPORTER",
    "OTEL_METRICS_EXPORTER",
    "OTEL_TRACES_SAMPLER",
    "OTEL_TRACES_SAMPLER_ARG",
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_CERTIFICATE",
    "OTEL_EXPORTER_OTLP_TIMEOUT",
    "OTEL_EXPORTER_OTLP_TRACES_TIMEOUT",
    "OTEL_EXPORTER_OTLP_METRICS_TIMEOUT",
    "OTEL_EXPORTER_OTLP_HEADERS",
    "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
    "OTEL_EXPORTER_OTLP_METRICS_HEADERS",
    // read only to say that they are not supported
    "OTEL_EXPORTER_OTLP_PROTOCOL",
    "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL",
    "OTEL_EXPORTER_OTLP_METRICS_PROTOCOL",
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

/// The values of the `OTEL_*` variables of [`NAMES`].
///
/// ```
/// use semaffore_otel::Variables;
///
/// let variables = Variables::read(|name| (name == "OTEL_SERVICE_NAME").then(|| "relay".to_owned()));
/// assert_eq!(variables.get("OTEL_SERVICE_NAME"), Some("relay"));
/// assert_eq!(variables.get("OTEL_TRACES_SAMPLER"), None);
/// ```
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Variables(BTreeMap<String, String>);

/// A collector URL can carry a password or a token, so only the names that are set are shown.
impl std::fmt::Debug for Variables {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

impl Variables {
    /// Read the variables through `lookup` (the binary passes the process environment).
    #[must_use]
    pub fn read(lookup: impl Fn(&str) -> Option<String>) -> Self {
        let read: BTreeMap<String, String> = NAMES
            .iter()
            .filter_map(|name| lookup(name).map(|value| ((*name).to_owned(), value)))
            .collect();
        for (name, value) in &read {
            if name.ends_with("_HEADERS") {
                redact_headers(value);
            } else if name.ends_with("_ENDPOINT") {
                redact_url_password_in_panics(value);
            }
        }
        Self(read)
    }

    /// The value of a variable; a variable that is set and empty counts as not set.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0
            .get(name)
            .map(String::as_str)
            .filter(|value| !value.is_empty())
    }
}
