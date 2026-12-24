//! Trace context propagator construction from `OTEL_PROPAGATORS`, matching Go `autoprop`.

use std::collections::BTreeSet;

use opentelemetry::propagation::{TextMapCompositePropagator, TextMapPropagator};
use opentelemetry_propagator_b3::B3Encoding;
use opentelemetry_sdk::propagation::{BaggagePropagator, TraceContextPropagator};

/// Build the composite text-map propagator named by `OTEL_PROPAGATORS`.
///
/// An absent or blank specification defaults to W3C `tracecontext` and `baggage`, matching Go
/// `autoprop.NewTextMapPropagator`. Supports `tracecontext`, `baggage`, `b3`, `b3multi`, and
/// `none`; duplicate entries are deduplicated and unsupported names are skipped
/// ([`supported_propagators`] tells whether there is one).
///
/// ```
/// use opentelemetry::propagation::TextMapPropagator;
/// use semaffore_otel::build_propagator;
///
/// let prop = build_propagator(Some("b3"));
/// let fields: Vec<&str> = prop.fields().collect();
/// assert_eq!(fields, vec!["b3"]);
/// ```
#[must_use]
pub fn build_propagator(spec: Option<&str>) -> TextMapCompositePropagator {
    let raw = spec.unwrap_or("").trim();
    if raw.is_empty() {
        return TextMapCompositePropagator::new(vec![
            Box::new(TraceContextPropagator::new()),
            Box::new(BaggagePropagator::new()),
        ]);
    }
    let mut seen = BTreeSet::new();
    let mut list: Vec<Box<dyn TextMapPropagator + Send + Sync>> = Vec::new();
    for token in raw.split(',') {
        let name = token.trim().to_ascii_lowercase();
        if name.is_empty() || !seen.insert(name.clone()) {
            continue;
        }
        match name.as_str() {
            "tracecontext" => list.push(Box::new(TraceContextPropagator::new())),
            "baggage" => list.push(Box::new(BaggagePropagator::new())),
            "b3" => list.push(Box::new(
                opentelemetry_propagator_b3::Propagator::with_encoding(B3Encoding::SingleHeader),
            )),
            "b3multi" => list.push(Box::new(
                opentelemetry_propagator_b3::Propagator::with_encoding(B3Encoding::MultipleHeader),
            )),
            // the start of the relay names the variable for an entry that is not supported
            _ => {}
        }
    }
    TextMapCompositePropagator::new(list)
}

/// Whether every entry of `OTEL_PROPAGATORS` is one that [`build_propagator`] takes.
///
/// ```
/// use semaffore_otel::supported_propagators;
///
/// assert!(supported_propagators("tracecontext, b3"));
/// assert!(!supported_propagators("jaeger"));
/// ```
#[must_use]
pub fn supported_propagators(spec: &str) -> bool {
    spec.split(',').all(|token| {
        matches!(
            token.trim().to_ascii_lowercase().as_str(),
            "" | "tracecontext" | "baggage" | "b3" | "b3multi" | "none"
        )
    })
}

/// Return the sorted, deduplicated header field names of [`build_propagator`].
///
/// ```
/// use semaffore_otel::propagator_fields;
///
/// assert_eq!(
///     propagator_fields(None),
///     vec!["baggage", "traceparent", "tracestate"]
/// );
/// assert!(propagator_fields(Some("none")).is_empty());
/// ```
#[must_use]
pub fn propagator_fields(spec: Option<&str>) -> Vec<String> {
    let propagator = build_propagator(spec);
    let mut fields: Vec<String> = propagator.fields().map(str::to_owned).collect();
    fields.sort();
    fields.dedup();
    fields
}
