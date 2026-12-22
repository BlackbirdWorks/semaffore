//! OpenTelemetry resource construction using community detectors without leaking CLI arguments.

use opentelemetry::KeyValue;
use opentelemetry_resource_detectors::{
    ContainerResourceDetector, HostResourceDetector, OsResourceDetector, ProcessResourceDetector,
};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::resource::{ResourceDetector, TelemetryResourceDetector};
use opentelemetry_semantic_conventions::attribute;

use crate::{DEFAULT_SERVICE, Variables};

/// Wraps [`ProcessResourceDetector`] to strip command-line arguments and add executable metadata.
///
/// CLI arguments may contain secrets or paths that must never be exported; executable name and
/// path match Go's `resource.WithProcessExecutableName` and `WithProcessExecutablePath`.
struct SafeProcessDetector;

impl ResourceDetector for SafeProcessDetector {
    fn detect(&self) -> Resource {
        let mut attrs: Vec<KeyValue> = ProcessResourceDetector
            .detect()
            .iter()
            .filter(|(key, _)| {
                key.as_str() != attribute::PROCESS_COMMAND_ARGS
                    && key.as_str() != attribute::PROCESS_COMMAND_LINE
            })
            .map(|(key, value)| KeyValue::new(key.clone(), value.clone()))
            .collect();
        if let Ok(path) = std::env::current_exe() {
            if let Some(name) = path.file_name().and_then(|file| file.to_str()) {
                attrs.push(KeyValue::new(
                    attribute::PROCESS_EXECUTABLE_NAME,
                    name.to_owned(),
                ));
            }
            attrs.push(KeyValue::new(
                attribute::PROCESS_EXECUTABLE_PATH,
                path.to_string_lossy().into_owned(),
            ));
        }
        Resource::builder_empty().with_attributes(attrs).build()
    }
}

/// Parse `OTEL_RESOURCE_ATTRIBUTES` pairs, percent-decoding values per the OpenTelemetry spec.
///
/// ```
/// assert_eq!(
///     semaffore_otel::parse_resource_attributes("team=core%20api, region=eu"),
///     vec![
///         ("team".to_owned(), "core api".to_owned()),
///         ("region".to_owned(), "eu".to_owned()),
///     ]
/// );
/// ```
#[must_use]
pub fn parse_resource_attributes(raw: &str) -> Vec<(String, String)> {
    raw.split(',')
        .filter_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            let key = key.trim();
            if key.is_empty() {
                return None;
            }
            let decoded = percent_encoding::percent_decode_str(value.trim())
                .decode_utf8_lossy()
                .into_owned();
            Some((key.to_owned(), decoded))
        })
        .collect()
}

/// Build the relay's OpenTelemetry [`Resource`] without reading process environment globals.
///
/// Precedence matches Go `initResource`: detected attributes first, then relay defaults
/// (`service.name = "semaffore"`, `service.version`), then `OTEL_RESOURCE_ATTRIBUTES`, then
/// `OTEL_SERVICE_NAME`, and finally `service_name` from the bootstrap file.
///
/// ```
/// use opentelemetry::Key;
/// use semaffore_otel::{Variables, build_resource};
///
/// let vars = Variables::read(|name| {
///     (name == "OTEL_RESOURCE_ATTRIBUTES").then(|| "region=eu".to_owned())
/// });
/// let res = build_resource(Some("relay"), "1.2.3", &vars);
/// assert_eq!(
///     res.get(&Key::from_static_str("service.name")).map(|v| v.to_string()),
///     Some("relay".to_owned())
/// );
/// assert_eq!(
///     res.get(&Key::from_static_str("region")).map(|v| v.to_string()),
///     Some("eu".to_owned())
/// );
/// ```
#[must_use]
pub fn build_resource(
    service_name: Option<&str>,
    version: &str,
    variables: &Variables,
) -> Resource {
    let mut builder = Resource::builder_empty()
        .with_detectors(&[
            Box::new(TelemetryResourceDetector),
            Box::new(OsResourceDetector),
            Box::new(HostResourceDetector::default()),
            Box::new(ContainerResourceDetector),
            Box::new(SafeProcessDetector),
        ])
        .with_attributes([
            KeyValue::new(attribute::SERVICE_NAME, DEFAULT_SERVICE),
            KeyValue::new(attribute::SERVICE_VERSION, version.to_owned()),
        ]);
    if let Some(raw) = variables.get("OTEL_RESOURCE_ATTRIBUTES") {
        let attrs = parse_resource_attributes(raw)
            .into_iter()
            .filter(|(key, value)| key != attribute::SERVICE_NAME || !value.is_empty())
            .map(|(key, value)| KeyValue::new(key, value));
        builder = builder.with_attributes(attrs);
    }
    if let Some(name) = variables.get("OTEL_SERVICE_NAME") {
        builder = builder.with_service_name(name.to_owned());
    }
    if let Some(name) = service_name.filter(|name| !name.is_empty()) {
        builder = builder.with_service_name(name.to_owned());
    }
    builder.build()
}
