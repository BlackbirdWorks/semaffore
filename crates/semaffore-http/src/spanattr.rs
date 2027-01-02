//! What the operator chose to put on the evaluation spans (Go `pkgs/spanattr`, `helper/span.go`).
//!
//! Request headers and flag metadata keys: the lists of the bootstrap, and for one flag the ones that the flag adds.

use std::borrow::Cow;

use axum::http::{HeaderMap, header};
use semaffore_config::{Flag, check_span_header};
use semaffore_core::{Attr, Child};
use semaffore_eval::Outcome;
use serde_json::Value;
use smallvec::SmallVec;

/// The longest value of a span attribute: a longer one is cut on a character boundary.
const MAX_VALUE_BYTES: usize = 256;
/// The most values of one header that a span gets.
const MAX_HEADER_VALUES: usize = 8;

/// The entries of `observability.tracing.spanAttributes`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SpanEntries {
    /// Headers of every evaluation span.
    pub request_headers: Vec<String>,
    /// Flag metadata keys of the span of a single evaluation.
    pub flag_metadata: Vec<String>,
    /// Headers that neither the bootstrap nor a flag may ask for.
    pub refused_headers: Vec<String>,
}

fn capped(value: &str) -> String {
    let end = value.floor_char_boundary(MAX_VALUE_BYTES);
    value.get(..end).unwrap_or_default().to_owned()
}

fn scalar(value: &Value) -> Option<Attr> {
    match value {
        Value::String(text) => Some(Attr::Str(capped(text))),
        Value::Bool(flag) => Some(Attr::Bool(*flag)),
        Value::Number(number) => Some(match number.as_i64() {
            Some(whole) => Attr::Int(whole),
            None if number.is_u64() => Attr::Str(number.to_string()),
            None => Attr::Float(number.as_f64()?.to_bits()),
        }),
        Value::Null | Value::Array(_) | Value::Object(_) => None,
    }
}

impl SpanEntries {
    fn record_headers<'a>(
        &self,
        span: &mut Child,
        headers: &HeaderMap,
        names: impl Iterator<Item = &'a String>,
    ) {
        let mut seen: SmallVec<[Cow<'a, str>; 8]> = SmallVec::new();
        for name in names {
            let lower = if name.bytes().any(|b| b.is_ascii_uppercase()) {
                Cow::Owned(name.to_ascii_lowercase())
            } else {
                Cow::Borrowed(name.as_str())
            };
            // the tag that a client sends back can be derived from the API key
            if lower == header::IF_NONE_MATCH.as_str()
                || check_span_header(&lower, &self.refused_headers).is_err()
                || seen.iter().any(|item| item.as_ref() == lower.as_ref())
            {
                continue;
            }
            let values: Vec<String> = headers
                .get_all(lower.as_ref())
                .iter()
                .take(MAX_HEADER_VALUES)
                .map(|value| capped(&String::from_utf8_lossy(value.as_bytes())))
                .collect();
            if !values.is_empty() {
                span.set_named(&format!("http.request.header.{lower}"), Attr::Strs(values));
            }
            seen.push(lower);
        }
    }

    /// The span of a request that answers many flags, or none: the headers of the bootstrap (Go `SpanRequestHeaders`).
    pub(crate) fn record_request(&self, span: &mut Child, headers: &HeaderMap) {
        if span.is_on() && !self.request_headers.is_empty() {
            self.record_headers(span, headers, self.request_headers.iter());
        }
    }

    /// The span of one evaluation: the entries of the bootstrap and of the flag (Go `SpanFlagAttributes`).
    pub(crate) fn record_flag(
        &self,
        span: &mut Child,
        headers: &HeaderMap,
        flag: Option<&Flag>,
        outcome: &Outcome<'_>,
    ) {
        if !span.is_on() {
            return;
        }
        let own = flag.and_then(|flag| flag.span_attributes.as_ref());
        if !self.request_headers.is_empty()
            || own.is_some_and(|own| !own.request_headers.is_empty())
        {
            self.record_headers(
                span,
                headers,
                self.request_headers
                    .iter()
                    .chain(own.iter().flat_map(|own| own.request_headers.iter())),
            );
        }
        let mut seen: SmallVec<[&str; 8]> = SmallVec::new();
        for key in self
            .flag_metadata
            .iter()
            .chain(own.iter().flat_map(|own| own.flag_metadata.iter()))
        {
            if key.is_empty() || seen.contains(&key.as_str()) {
                continue;
            }
            seen.push(key.as_str());
            // the rule name is not in the flag's metadata, and takes the place of a flag entry of that name
            let value = match outcome.evaluated_rule_name() {
                Some(name) if key == "evaluatedRuleName" => Some(Attr::Str(name.to_owned())),
                Some(_) | None => outcome.metadata.get(key).and_then(scalar),
            };
            if let Some(value) = value {
                span.set_named(&format!("flagEvaluation.metadata.{key}"), value);
            }
        }
    }
}
