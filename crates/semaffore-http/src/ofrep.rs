//! The OFREP evaluation handlers: port of semaphore `internal/relay/handler/ofrep` (`evaluate.go`, `reason.go`,
//! `metadata.go`, `decode.go`).

use crate::tag;
use crate::{
    Admitted, CloseUnread, JSON, READ_TIMEOUT, ReadError, bulk_response, json_body,
    json_bytes_response, matches_tag, request::BodyError,
};
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::sync::Arc;

use axum::Extension;
use axum::body::{Body, Bytes, to_bytes};
use axum::extract::{Request, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::Response;
use http_body_util::LengthLimitError;
use percent_encoding::percent_decode_str;
use semaffore_eval::{AnswerMetadata, Context, ErrorCode, NoKey, Outcome, Reason};
use serde::ser::SerializeMap;
use serde::{Serialize, Serializer};
use serde_json::Value;
use utoipa::ToSchema;

use semaffore_config::gojson;

use crate::{
    EVALUATE_ONE, OFREP_TAG, Refused,
    auth::Refusal,
    configsync,
    request::EvaluationRequest,
    server::{AppState, EVALUATE_BULK},
    sse,
};
use semaffore_core::{
    Attr, BulkEvaluation, Child, FlagSetState, Snapshot, SpanKind, Trace, evaluate_entry_in,
};

const CACHEABLE: &str = "semaphore_cacheable";
const LEGACY_CACHEABLE: &str = "gofeatureflag_cacheable";
const RULE_NAME: &str = "evaluatedRuleName";
const DEFAULT_RULE: &str = "semaphore_defaultRule";
const SEGMENT_STATUS: &str = "semaphore_segmentStatus";
/// Initial per-flag buffer reservation for a streamed bulk JSON body.
const BULK_ITEM_BYTES: usize = 144;
const HEX: [u8; 16] = *b"0123456789abcdef";

#[derive(Serialize, ToSchema)]
#[schema(as = serverEvaluationSuccess)]
struct Single<'a> {
    key: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Value>)]
    value: Option<&'a Value>,
    reason: &'static str,
    variant: &'a str,
    #[serde(skip_serializing_if = "Metadata::is_empty")]
    #[schema(value_type = Object, required = false)]
    metadata: Metadata<'a>,
}

#[derive(Serialize, ToSchema)]
#[schema(as = bulkEvaluationItem)]
struct Item<'a> {
    key: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Value>)]
    value: Option<&'a Value>,
    reason: &'static str,
    variant: &'a str,
    #[serde(skip_serializing_if = "Metadata::is_empty")]
    #[schema(value_type = Object, required = false)]
    metadata: Metadata<'a>,
    #[serde(rename = "errorCode", skip_serializing_if = "Option::is_none")]
    error_code: Option<&'static str>,
    #[serde(rename = "errorDetails", skip_serializing_if = "Option::is_none")]
    error_details: Option<String>,
}

/// What the relay adds to the metadata of a flag, in the order of the names.
const ADDED: [&str; 5] = [
    RULE_NAME,
    LEGACY_CACHEABLE,
    CACHEABLE,
    DEFAULT_RULE,
    SEGMENT_STATUS,
];

#[derive(Clone, Copy)]
enum Added<'a> {
    Set,
    Text(&'a str),
}

impl Serialize for Added<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Set => serializer.serialize_bool(true),
            Self::Text(text) => serializer.serialize_str(text),
        }
    }
}

/// The `metadata` object of an answer: the scalar entries of the flag, borrowed, and the entries of the relay, which
/// replace a flag entry of the same name. Both are written in the order of the names, as one map would hold them.
struct Metadata<'a> {
    /// The metadata of the flag.
    held: &'a AnswerMetadata,
    /// The entries of the relay, by the place of their name in [`ADDED`].
    added: [Option<Added<'a>>; 5],
    /// The flag uses a dynamic segment: the cacheable keys it wrote itself are dropped (semaphore
    /// `dropCacheableKeys`).
    drop_cacheable: bool,
}

impl Metadata<'_> {
    fn held(&self) -> impl Iterator<Item = (&str, &Value)> {
        let all_scalar = self.held.all_scalar();
        let drop_cacheable = self.drop_cacheable && self.held.has_cacheable();
        self.held
            .iter()
            .filter(move |(_, v)| {
                all_scalar || matches!(v, Value::Bool(_) | Value::String(_) | Value::Number(_))
            })
            .filter(move |(name, _)| {
                !(drop_cacheable && [CACHEABLE, LEGACY_CACHEABLE].contains(name))
            })
    }

    fn is_empty(&self) -> bool {
        if self.added.iter().any(Option::is_some) {
            return false;
        }
        if self.held.is_empty() {
            return true;
        }
        if self.held.all_scalar() && !(self.drop_cacheable && self.held.has_cacheable()) {
            return false;
        }
        self.held().next().is_none()
    }
}

impl Serialize for Metadata<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        if self.added.iter().all(Option::is_none) {
            for (name, value) in self.held() {
                map.serialize_entry(name, value)?;
            }
            return map.end();
        }
        let mut added = ADDED
            .into_iter()
            .zip(self.added)
            .filter_map(|(name, value)| Some((name, value?)))
            .peekable();
        for (name, value) in self.held() {
            while let Some((before, entry)) = added.next_if(|(other, _)| *other < name) {
                map.serialize_entry(before, &entry)?;
            }
            if added.peek().is_none_or(|(other, _)| *other != name) {
                map.serialize_entry(name, value)?;
            }
        }
        for (name, entry) in added {
            map.serialize_entry(name, &entry)?;
        }
        map.end()
    }
}

#[derive(Serialize, ToSchema)]
#[schema(as = bulkEvaluationSuccess)]
struct Bulk<'a> {
    #[schema(value_type = Vec<Item>)]
    flags: Items<'a>,
    #[serde(rename = "eventStreams", skip_serializing_if = "Option::is_none")]
    event_streams: Option<[sse::EventStream<'a>; 1]>,
}

/// The items of a bulk answer, each made as the writer reaches it: no second list beside the outcomes.
struct Items<'a> {
    outcomes: &'a [(&'a str, Outcome<'a>)],
    legacy_only: bool,
}

impl Serialize for Items<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(
            self.outcomes
                .iter()
                .map(|(key, outcome)| item(key, outcome, self.legacy_only)),
        )
    }
}

#[derive(Serialize, ToSchema)]
#[schema(as = evaluationFailure)]
struct EvaluateError<'a> {
    #[serde(rename = "errorCode")]
    error_code: &'a str,
    #[serde(rename = "errorDetails")]
    error_details: String,
    reason: &'static str,
    key: &'a str,
}

#[derive(Serialize, ToSchema)]
#[schema(as = flagNotFound)]
struct NotFound<'a> {
    #[serde(rename = "errorCode")]
    error_code: &'static str,
    #[serde(rename = "errorDetails")]
    error_details: String,
    key: &'a str,
}

#[derive(Serialize, ToSchema)]
#[schema(as = bulkEvaluationFailure)]
struct CommonError {
    #[serde(rename = "errorCode")]
    error_code: &'static str,
    #[serde(rename = "errorDetails")]
    error_details: String,
    reason: &'static str,
}

const fn invalid_context(details: String) -> CommonError {
    CommonError {
        error_code: "INVALID_CONTEXT",
        error_details: details,
        reason: "ERROR",
    }
}

impl ReadError {
    /// `answer` to this refusal made before the body was read whole: one that leaves it unread, or unfinished, closes
    /// the connection.
    pub(crate) fn closing(&self, mut answer: Response) -> Response {
        if matches!(self, Self::Unsupported | Self::TooLarge(_) | Self::Late) {
            answer.extensions_mut().insert(CloseUnread);
        }
        answer
    }

    pub(crate) fn details(&self) -> String {
        match self {
            Self::Unsupported => "code=415, message=Unsupported Media Type".to_owned(),
            Self::TooLarge(limit) => format!("the request body is too large: the limit is {limit}"),
            Self::Bad | Self::Late => "code=400, message=Bad Request".to_owned(),
        }
    }
}

async fn read_eval_context(
    headers: &HeaderMap,
    body: Body,
    settings: &crate::Settings,
    read_flag_list: bool,
) -> Result<Option<(Context, BTreeSet<String>)>, ReadError> {
    let limit = settings.max_body_bytes;
    let declared = declared_length(headers);
    if declared == Some(0) {
        return Ok(None);
    }
    if declared.is_some_and(|d| d > limit) {
        return Err(ReadError::TooLarge(limit));
    }
    if !ReadError::is_json(headers) {
        return Err(ReadError::Unsupported);
    }
    let bytes = read_limited(body, limit).await?;
    if bytes.is_empty() {
        return Ok(None);
    }
    // a body `null` decodes to an empty request in Go: the context is missing, which is not a bad body
    crate::decode_eval_context(
        &bytes,
        settings.allow_context_date_time,
        read_flag_list,
        &settings.context_enrichment,
    )
    .map_err(|_| ReadError::Bad)
}

fn invalid_context_response(key: &str, error_details: String) -> Response {
    json_body(
        StatusCode::BAD_REQUEST,
        &EvaluateError {
            error_code: "INVALID_CONTEXT",
            error_details,
            reason: "ERROR",
            key,
        },
    )
}

fn declared_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
}

fn write_meta_prefix(out: &mut Vec<u8>, first: &mut bool) {
    if *first {
        out.extend_from_slice(b",\"metadata\":{");
        *first = false;
    } else {
        out.push(b',');
    }
}

fn write_metadata_entry(out: &mut Vec<u8>, first: &mut bool, name: &str, value: &Value) {
    write_meta_prefix(out, first);
    gojson::write_str(out, name);
    out.push(b':');
    gojson::write_value(out, value);
}

fn write_added_entry(out: &mut Vec<u8>, first: &mut bool, name: &str, entry: Added<'_>) {
    write_meta_prefix(out, first);
    gojson::write_str(out, name);
    out.push(b':');
    match entry {
        Added::Set => out.extend_from_slice(b"true"),
        Added::Text(text) => gojson::write_str(out, text),
    }
}

/// Write `,"metadata":{...}` in Go-JSON format in one pass; writes nothing when empty.
fn write_metadata_field(out: &mut Vec<u8>, metadata: &Metadata<'_>) {
    let mut first = true;
    if metadata.added.iter().all(Option::is_none) {
        if metadata.held.is_empty() {
            return;
        }
        for (name, value) in metadata.held() {
            write_metadata_entry(out, &mut first, name, value);
        }
        if !first {
            out.push(b'}');
        }
        return;
    }
    let mut added = ADDED
        .into_iter()
        .zip(metadata.added)
        .filter_map(|(name, value)| Some((name, value?)))
        .peekable();
    for (name, value) in metadata.held() {
        while let Some((before, entry)) = added.next_if(|(other, _)| *other < name) {
            write_added_entry(out, &mut first, before, entry);
        }
        if added.peek().is_none_or(|(other, _)| *other != name) {
            write_metadata_entry(out, &mut first, name, value);
        }
    }
    for (name, entry) in added {
        write_added_entry(out, &mut first, name, entry);
    }
    if !first {
        out.push(b'}');
    }
}

/// Write an OFREP single evaluation response directly in Go-JSON format.
fn write_single_json(out: &mut Vec<u8>, key: &str, outcome: &Outcome<'_>, metadata: &Metadata<'_>) {
    out.extend_from_slice(b"{\"key\":");
    gojson::write_str(out, key);
    if outcome.reason != Reason::Disabled
        && let Some(value) = outcome.value.as_deref()
    {
        out.extend_from_slice(b",\"value\":");
        gojson::write_value(out, value);
    }
    out.extend_from_slice(b",\"reason\":\"");
    out.extend_from_slice(ofrep_reason(outcome.reason).as_bytes());
    out.extend_from_slice(b"\",\"variant\":");
    gojson::write_str(out, &outcome.variation);
    write_metadata_field(out, metadata);
    out.extend_from_slice(b"}\n");
}

/// Write one OFREP bulk item directly in Go-JSON format matching [`Item`] field order.
fn write_bulk_item_json(out: &mut Vec<u8>, key: &str, outcome: &Outcome<'_>, legacy_only: bool) {
    let failed = outcome.reason == Reason::Error;
    let metadata = Metadata {
        held: outcome.metadata,
        added: added(outcome, legacy_only, false),
        drop_cacheable: outcome.dynamic_segment,
    };
    out.extend_from_slice(b"{\"key\":");
    gojson::write_str(out, key);
    if !matches!(outcome.reason, Reason::Disabled | Reason::Error)
        && let Some(value) = outcome.value.as_deref()
    {
        out.extend_from_slice(b",\"value\":");
        gojson::write_value(out, value);
    }
    out.extend_from_slice(b",\"reason\":\"");
    let reason = if failed {
        "ERROR"
    } else {
        ofrep_reason(outcome.reason)
    };
    out.extend_from_slice(reason.as_bytes());
    out.extend_from_slice(b"\",\"variant\":");
    let variant = if failed { "" } else { &outcome.variation };
    gojson::write_str(out, variant);
    write_metadata_field(out, &metadata);
    if failed {
        out.extend_from_slice(b",\"errorCode\":\"");
        out.extend_from_slice(error_code(outcome).as_bytes());
        out.extend_from_slice(b"\",\"errorDetails\":");
        gojson::write_str(out, &details(outcome, key));
    }
    out.push(b'}');
}

fn map_body_error(err: &axum::Error, limit: u64) -> ReadError {
    let mut source: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(err);
    while let Some(inner) = source {
        if inner.is::<LengthLimitError>() {
            return ReadError::TooLarge(limit);
        }
        source = inner.source();
    }
    ReadError::Bad
}

async fn read_limited(body: Body, limit: u64) -> Result<Bytes, ReadError> {
    let max = usize::try_from(limit).unwrap_or(usize::MAX);
    let mut collect = std::pin::pin!(to_bytes(body, max));
    // Skip timer registration and clock reads when the body is already buffered or empty.
    if let Some(ready) = std::future::poll_fn(|cx| {
        std::task::Poll::Ready(match collect.as_mut().poll(cx) {
            std::task::Poll::Ready(result) => Some(result),
            std::task::Poll::Pending => None,
        })
    })
    .await
    {
        return ready.map_err(|err| map_body_error(&err, limit));
    }
    tokio::time::timeout(READ_TIMEOUT, collect)
        .await
        .map_err(|_| ReadError::Late)?
        .map_err(|err| map_body_error(&err, limit))
}

const fn ofrep_reason(reason: Reason) -> &'static str {
    match reason {
        Reason::Static => "STATIC",
        Reason::TargetingMatch | Reason::Default => "TARGETING_MATCH",
        Reason::Split | Reason::TargetingMatchSplit => "SPLIT",
        Reason::Disabled => "DISABLED",
        Reason::Error => "UNKNOWN",
    }
}

fn error_code(outcome: &Outcome<'_>) -> &'static str {
    outcome.error_code.map_or("GENERAL", ErrorCode::as_str)
}

/// The one flag a request asks for.
#[derive(Clone, Copy)]
struct Asked<'a> {
    set: Option<&'a FlagSetState>,
    flag_key: &'a str,
    headers: &'a HeaderMap,
    ctx: &'a Context,
}

/// Go `flagEvaluation`: the evaluation under its span, a child of the server span.
async fn evaluate_in_span<'a>(
    asked: Asked<'a>,
    state: &AppState,
    trace: Option<Extension<Trace>>,
) -> Option<Outcome<'a>> {
    let mut span = trace
        .map_or_else(Trace::off, |Extension(trace)| trace)
        .child("flagEvaluation", SpanKind::Internal);
    let Asked {
        set,
        flag_key,
        headers,
        ctx,
    } = asked;
    // the one search for the flag
    let found = set.and_then(|set| Some((set, set.flags.get(flag_key)?)));
    let outcome = match found {
        Some((set, entry)) => {
            Some(evaluate_entry_in(set, (flag_key, entry), ctx, &*state.clock, &mut span).await)
        }
        None => None,
    };
    if let Some(outcome) = outcome.as_ref().filter(|o| o.reason != Reason::Error) {
        describe_evaluation(&mut span, flag_key, outcome);
        if span.is_on() {
            state.settings.span_entries.record_flag(
                &mut span,
                headers,
                found.map(|(_, entry)| entry.flag()),
                outcome,
            );
        }
    } else {
        // a failed evaluation has the request headers of the bootstrap alone
        state
            .settings
            .span_entries
            .record_request(&mut span, headers);
    }
    outcome
}

/// The attributes of the span of a single evaluation (Go `flagEvaluation.*`): the flag key and the outcome, never the
/// value of the flag or anything of the evaluation context.
fn describe_evaluation(span: &mut Child, flag_key: &str, outcome: &Outcome<'_>) {
    span.set_with("flagEvaluation.flagName", || Attr::Str(flag_key.to_owned()));
    span.set(
        "flagEvaluation.trackEvents",
        Attr::Bool(outcome.track_events),
    );
    span.set_with("flagEvaluation.variant", || {
        Attr::Str(outcome.variation.as_ref().to_owned())
    });
    span.set("flagEvaluation.failed", Attr::Bool(false));
    span.set_with("flagEvaluation.version", || {
        Attr::Str(outcome.version.as_deref().unwrap_or_default().to_owned())
    });
    span.set_with("flagEvaluation.reason", || {
        Attr::Str(outcome.reason.as_str().to_owned())
    });
    span.set_with("flagEvaluation.errorCode", || {
        Attr::Str(outcome.error_code.map_or("", ErrorCode::as_str).to_owned())
    });
    span.set("flagEvaluation.cacheable", Attr::Bool(outcome.cacheable));
}

/// semaphore `EvaluationErrorDetails`.
fn details(outcome: &Outcome<'_>, key: &str) -> String {
    if outcome.no_key == Some(NoKey::EmptyValue) {
        "Error: Empty bucketing key".to_owned()
    } else if outcome.error_code == Some(ErrorCode::TargetingKeyMissing) {
        "Error: Empty targeting key".to_owned()
    } else {
        format!("Error while evaluating the flag: {key}")
    }
}

/// The entries the relay adds to the metadata of an answer that did not fail.
fn added<'a>(
    outcome: &'a Outcome<'_>,
    legacy_only: bool,
    cacheable: bool,
) -> [Option<Added<'a>>; 5] {
    let default_rule = outcome.reason == Reason::Default && !legacy_only;
    let status = outcome.segment_status.reported().filter(|_| !legacy_only);
    [
        outcome.evaluated_rule_name().map(Added::Text),
        cacheable.then_some(Added::Set),
        (cacheable && !legacy_only).then_some(Added::Set),
        default_rule.then_some(Added::Set),
        status.map(Added::Text),
    ]
}

fn flag_set_of(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<Option<Arc<FlagSetState>>, Response> {
    Admitted::authenticate(&state.registry.peek(), headers).map_err(Refusal::response)
}

/// The flag key of the path, its escapes decoded, one U+FFFD for each byte that is not UTF-8, as Go writes it.
fn flag_key_of(path: &str) -> Cow<'_, str> {
    let raw = path
        .strip_prefix(EVALUATE_BULK)
        .and_then(|rest| rest.strip_prefix('/'))
        .unwrap_or_default();
    if !raw.as_bytes().contains(&b'%') {
        return Cow::Borrowed(raw);
    }
    let bytes: Cow<'_, [u8]> = percent_decode_str(raw).into();
    Cow::Owned(BodyError::utf8_lossy_per_byte(&bytes).into_owned())
}

/// Evaluate one flag (OFREP).
#[utoipa::path(
    post,
    path = EVALUATE_ONE,
    tag = OFREP_TAG,
    params(("flagKey" = String, Path, description = "The key of the flag")),
    request_body = EvaluationRequest,
    responses(
        (status = 200, description = "The value of the flag", body = Single),
        (status = 400, description = "The request or the flag can not be evaluated", body = EvaluateError),
        (status = 401, description = "No key, or a wrong one", body = Refused),
        (status = 403, description = "Forbidden"),
        (status = 404, description = "No such flag", body = NotFound),
        (status = 500, description = "Internal server error", body = Refused),
    ),
    security(("XApiKeyAuth" = []), ("BearerAuth" = []), ()),
)]
pub async fn evaluate_one(
    State(state): State<AppState>,
    trace: Option<Extension<Trace>>,
    request: Request,
) -> Response {
    // the headers are taken out of the request: the `HeaderMap` extractor would copy them
    let (
        Parts {
            headers,
            uri,
            mut extensions,
            ..
        },
        body,
    ) = request.into_parts();
    let set = match Admitted::of(&mut extensions, &headers, &state.registry) {
        Ok(admitted) => admitted.set,
        Err(refusal) => return Refusal::response(refusal),
    };
    // after the authentication: the `Path` extractor would answer a bad key before it, in its own words
    let flag_key = flag_key_of(uri.path());
    let context = match read_eval_context(&headers, body, &state.settings, false).await {
        Ok(context) => context,
        Err(err) => {
            return err.closing(invalid_context_response(&flag_key, err.details()));
        }
    };
    let Some((ctx, _)) = context else {
        return invalid_context_response(
            &flag_key,
            "Semaphore requires an evaluation context in the request.".to_owned(),
        );
    };
    let details_text = || format!("Error while evaluating the flag: {flag_key}");
    let asked = Asked {
        set: set.as_deref(),
        flag_key: &flag_key,
        headers: &headers,
        ctx: &ctx,
    };
    let outcome = evaluate_in_span(asked, &state, trace).await;
    let Some(outcome) = outcome else {
        // a flag that the flag set does not hold is not usage (Go `Set.Count`)
        return json_body(
            StatusCode::NOT_FOUND,
            &NotFound {
                error_code: "FLAG_NOT_FOUND",
                error_details: details_text(),
                key: &flag_key,
            },
        );
    };
    if let Some(counters) = set.as_deref().and_then(FlagSetState::counters) {
        // every answer that holds the flag counts, an error and a disabled flag too (Go `countUsage` runs before the
        // reason is read)
        counters.count(&flag_key, state.clock.now().as_second());
    }
    if outcome.reason == Reason::Error {
        return json_body(
            StatusCode::BAD_REQUEST,
            &EvaluateError {
                error_code: error_code(&outcome),
                error_details: details_text(),
                reason: "ERROR",
                key: &flag_key,
            },
        );
    }
    let metadata = Metadata {
        held: outcome.metadata,
        added: added(
            &outcome,
            state.settings.disable_semaphore_metadata,
            outcome.cacheable,
        ),
        drop_cacheable: outcome.dynamic_segment,
    };
    let mut bytes = Vec::with_capacity(256);
    write_single_json(&mut bytes, &flag_key, &outcome, &metadata);
    json_bytes_response(StatusCode::OK, bytes)
}

struct StackHeader {
    bytes: [u8; 64],
    len: usize,
}

impl StackHeader {
    const fn new() -> Self {
        Self {
            bytes: [0; 64],
            len: 0,
        }
    }

    fn push_byte(&mut self, byte: u8) {
        if let Some(slot) = self.bytes.get_mut(self.len) {
            *slot = byte;
            self.len = self.len.saturating_add(1);
        }
    }

    fn push_hex(&mut self, src: &[u8]) {
        for &byte in src {
            if let Some(&hi) = HEX.get(usize::from(byte >> 4)) {
                self.push_byte(hi);
            }
            if let Some(&lo) = HEX.get(usize::from(byte & 0x0f)) {
                self.push_byte(lo);
            }
        }
    }

    fn as_bytes(&self) -> &[u8] {
        self.bytes.get(..self.len).unwrap_or_default()
    }
}

impl std::fmt::Write for StackHeader {
    fn write_str(&mut self, text: &str) -> std::fmt::Result {
        let src = text.as_bytes();
        let end = self.len.checked_add(src.len()).ok_or(std::fmt::Error)?;
        let dst = self.bytes.get_mut(self.len..end).ok_or(std::fmt::Error)?;
        dst.copy_from_slice(src);
        self.len = end;
        Ok(())
    }
}

fn tag_of(body: &[u8]) -> HeaderValue {
    // the library of TLS: its assembly is faster than plain Rust on a processor without SHA instructions
    let digest = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA1_FOR_LEGACY_USE_ONLY, body);
    let mut buf = StackHeader::new();
    buf.push_byte(b'"');
    let _ = write!(buf, "{}-", body.len());
    buf.push_hex(digest.as_ref());
    buf.push_byte(b'"');
    HeaderValue::from_bytes(buf.as_bytes()).unwrap_or_else(|_| HeaderValue::from_static("\"\""))
}

/// Go `countUsage`: the answer holds the flags of the list that the set holds (all when the list is empty), each once,
/// and it counts as well when the client answers 304: it holds the answer and uses its flags.
fn count_usage(state: &AppState, set: Option<&FlagSetState>, wanted: &BTreeSet<String>) {
    if let Some(counters) = set.and_then(FlagSetState::counters) {
        counters.count_list(wanted, state.clock.now().as_second());
    }
}

/// Go `EvaluateCtrl.BulkEvaluate`: a client that names a newer configuration than the flag set serves makes the relay
/// look at its sources, once, bounded. A request without the parameters never gets here. The flag set is read again
/// afterwards: whatever the check found, the answer is what the relay serves now (a key that the new generation removed
/// gets the answer a new request would get).
async fn checked_set(
    state: &AppState,
    headers: &HeaderMap,
    compared: Option<(configsync::Target, Arc<Snapshot>)>,
    (set, trace): (Option<Arc<FlagSetState>>, Option<&Extension<Trace>>),
) -> Result<Option<Arc<FlagSetState>>, Response> {
    if let Some((target, snapshot)) = compared
        && let Some(check) = state.settings.config_check.as_deref()
        && configsync::behind(&snapshot, set.as_ref(), &target)
    {
        // the flag sets whose places are looked at: the set itself, the keyless sets for the merged public one
        let (slot, names) = names_of(&snapshot, set.as_ref());
        // semaphore logs nothing here, whether the check finished or not
        let cause = trace.and_then(|Extension(trace)| trace.link());
        let _finished = check.check_for(&slot, &names, cause).await;
        return flag_set_of(state, headers);
    }
    Ok(set)
}

/// The config version that the query of a request names, where the relay checks them.
fn config_target(state: &AppState, uri: &axum::http::Uri) -> Option<configsync::Target> {
    state.settings.config_check.as_deref()?;
    configsync::Target::from_query(uri.query()?)
}

/// The bulk evaluation of a request that has a flag set.
async fn prepared<'a, 'c>(
    set: Option<&'a FlagSetState>,
    wanted: &'c BTreeSet<String>,
    ctx: &'c Context,
    span: &mut Child,
) -> Option<BulkEvaluation<'a, 'c>> {
    Some(BulkEvaluation::prepare(set?, wanted, ctx, span).await)
}

/// Go `noteBulk`: the size of the bulk evaluation on its span.
fn note_count(span: &mut Child, flags: usize) {
    span.set(
        "AllFlagsState.numberEvaluation",
        Attr::Int(i64::try_from(flags).unwrap_or(i64::MAX)),
    );
}

/// A remembered 304, its usage counted as that of the 200 it stands for (Go `noteNotModified`).
fn counted(
    state: &AppState,
    set: Option<&FlagSetState>,
    wanted: &BTreeSet<String>,
    response: Response,
) -> Response {
    count_usage(state, set, wanted);
    response
}

/// One flag of a bulk answer.
fn item<'a>(key: &'a str, outcome: &'a Outcome<'_>, legacy_only: bool) -> Item<'a> {
    let failed = outcome.reason == Reason::Error;
    // a bulk item does not say that it may be cached. A failed one keeps the metadata of its flag (semaphore
    // `failedAnswer`); `added` has nothing to add to it: no rule name, reason or segment status
    let metadata = Metadata {
        held: outcome.metadata,
        added: added(outcome, legacy_only, false),
        drop_cacheable: outcome.dynamic_segment,
    };
    Item {
        key,
        value: if matches!(outcome.reason, Reason::Disabled | Reason::Error) {
            None
        } else {
            outcome.value.as_deref()
        },
        reason: if failed {
            "ERROR"
        } else {
            ofrep_reason(outcome.reason)
        },
        variant: if failed { "" } else { &outcome.variation },
        metadata,
        error_code: failed.then(|| error_code(outcome)),
        error_details: failed.then(|| details(outcome, key)),
    }
}

/// Evaluate every flag of the flag set (OFREP).
#[utoipa::path(
    post,
    path = EVALUATE_BULK,
    tag = OFREP_TAG,
    params(
        ("If-None-Match" = Option<String>, Header, description = "The tag of the answer that the client holds"),
        ("flagConfigEtag" = Option<String>, Query, description = "The tag of a flag configuration that the client was told of"),
        ("flagConfigLastModified" = Option<String>, Query, description = "The time of a flag configuration that the client was told of"),
    ),
    request_body = EvaluationRequest,
    responses(
        (status = 200, description = "The values of the flags", body = Bulk,
            headers(("ETag" = String, description = "The tag of this answer"))),
        (status = 304, description = "The client holds this answer"),
        (status = 400, description = "The request can not be read", body = CommonError),
        (status = 401, description = "No key, or a wrong one", body = Refused),
        (status = 403, description = "Forbidden"),
        (status = 500, description = "Internal server error", body = Refused),
    ),
    security(("XApiKeyAuth" = []), ("BearerAuth" = []), ()),
)]
pub async fn evaluate_bulk(
    State(state): State<AppState>,
    uri: axum::http::Uri,
    trace: Option<Extension<Trace>>,
    request: Request,
) -> Response {
    let (
        Parts {
            headers,
            mut extensions,
            ..
        },
        body,
    ) = request.into_parts();
    let mut set = match Admitted::of(&mut extensions, &headers, &state.registry) {
        Ok(admitted) => admitted.set,
        Err(refusal) => return Refusal::response(refusal),
    };
    // the snapshot is held by a request that names a config version only; one snapshot then answers who asks and what
    // the target is compared with, even when a pass publishes during the body
    let compared = config_target(&state, &uri).map(|target| (target, state.registry.load()));
    if let Some((_, snapshot)) = &compared {
        set = match Admitted::check(snapshot, &headers) {
            Ok(admitted) => admitted.set,
            Err(refusal) => return Refusal::response(refusal),
        };
    }
    let context = match read_eval_context(&headers, body, &state.settings, true).await {
        Ok(context) => context,
        Err(err) => {
            let answer = json_body(StatusCode::BAD_REQUEST, &invalid_context(err.details()));
            return err.closing(answer);
        }
    };
    let Some((ctx, wanted)) = context else {
        return json_body(
            StatusCode::BAD_REQUEST,
            &invalid_context("Semaphore requires an evaluation context in the request.".to_owned()),
        );
    };
    let set = match checked_set(&state, &headers, compared, (set, trace.as_ref())).await {
        Ok(set) => set,
        Err(response) => return response,
    };
    let legacy_only = state.settings.disable_semaphore_metadata;
    // Go `AllFlagsState`: the span of the bulk evaluation, a child of the server span
    let mut span = trace
        .map_or_else(Trace::off, |Extension(trace)| trace)
        .child("AllFlagsState", SpanKind::Internal);
    state
        .settings
        .span_entries
        .record_request(&mut span, &headers);
    // Go `answerNotModified`, `noteNotModified`: a client that holds the tag of this answer costs no evaluation
    // the advertised URL carries the key of the caller, so two keys of one flag set have two bodies
    let advertised = state.settings.event_stream.as_deref();
    let caller = advertised.and_then(|_| Admitted::header_key(&headers).map(|(key, _)| key));
    let streams = advertised.map(|stream| [stream.of(caller)]);
    let stream = streams
        .as_ref()
        .and_then(|streams| gojson::to_vec(streams).ok());
    // one flag set and one set of segment answers, from the tag to the last byte
    let asked = tag::Asked {
        set: set.as_deref(),
        ctx: &ctx,
        wanted: &wanted,
        metadata_off: legacy_only,
        stream: stream.as_deref(),
    };
    // with no lookup to make, the tag is compared first: the 304 then has the spans of semaphore's
    let known = asked
        .inputs_without_lookups()
        .and_then(|inputs| asked.tag(&inputs));
    if let Some(response) = not_modified(known.as_ref(), &headers) {
        return counted(&state, set.as_deref(), &wanted, response);
    }
    let bulk = prepared(set.as_deref(), &wanted, &ctx, &mut span).await;
    let looked_up = match (&bulk, &known) {
        (Some(bulk), None) => bulk.tag_inputs().and_then(|inputs| asked.tag(&inputs)),
        _ => None,
    };
    if let Some(response) = not_modified(looked_up.as_ref(), &headers) {
        note_count(
            &mut span,
            bulk.as_ref().map_or(0, BulkEvaluation::flag_count),
        );
        drop(span);
        return counted(&state, set.as_deref(), &wanted, response);
    }
    let tag = known.or(looked_up);
    let (count, bytes, all_repeatable) =
        evaluate_bulk_body(bulk, &*state.clock, legacy_only, stream.as_deref()).await;
    note_count(&mut span, count);
    drop(span);
    count_usage(&state, set.as_deref(), &wanted);
    match tag {
        // a failure that the inputs do not decide must not be confirmed by them: no tag, so the next poll evaluates
        Some(tag) => answer(bytes, all_repeatable.then_some(tag)),
        None => tagged(&headers, bytes),
    }
}

async fn evaluate_bulk_body(
    bulk: Option<BulkEvaluation<'_, '_>>,
    clock: &(dyn semaffore_eval::Clock + Send + Sync),
    legacy_only: bool,
    stream: Option<&[u8]>,
) -> (usize, Vec<u8>, bool) {
    let Some(bulk) = bulk else {
        let mut bytes = Vec::with_capacity(32);
        bytes.extend_from_slice(b"{\"flags\":[]");
        finish_bulk_bytes(&mut bytes, stream);
        return (0, bytes, true);
    };
    let room = bulk
        .flag_count()
        .saturating_mul(BULK_ITEM_BYTES)
        .saturating_add(32);
    let mut bytes = Vec::with_capacity(room);
    bytes.extend_from_slice(b"{\"flags\":[");
    let mut first = true;
    let mut all_repeatable = true;
    let count = bulk
        .evaluate_each(clock, |key, outcome| {
            if first {
                first = false;
            } else {
                bytes.push(b',');
            }
            all_repeatable &= outcome
                .error_code
                .is_none_or(ErrorCode::follows_from_inputs);
            write_bulk_item_json(&mut bytes, key, &outcome, legacy_only);
        })
        .await;
    finish_bulk_bytes(&mut bytes, stream);
    (count, bytes, all_repeatable)
}

fn finish_bulk_bytes(bytes: &mut Vec<u8>, stream: Option<&[u8]>) {
    bytes.push(b']');
    if let Some(stream_bytes) = stream {
        bytes.extend_from_slice(b",\"eventStreams\":");
        bytes.extend_from_slice(stream_bytes);
    }
    bytes.extend_from_slice(b"}\n");
}

/// The 304 for a request that holds `tag`.
fn not_modified(tag: Option<&HeaderValue>, headers: &HeaderMap) -> Option<Response> {
    let tag = tag.filter(|tag| matches_tag(headers, tag.as_bytes()))?;
    let mut response = bulk_response(StatusCode::NOT_MODIFIED, Body::empty());
    response.headers_mut().insert(header::ETAG, tag.clone());
    Some(response)
}

/// The 200 with a bulk body.
fn answer(bytes: Vec<u8>, tag: Option<HeaderValue>) -> Response {
    let mut response = bulk_response(StatusCode::OK, Body::from(bytes));
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(JSON));
    if let Some(tag) = tag {
        headers.insert(header::ETAG, tag);
    }
    response
}

/// Go `writeTagged`, for an answer that the date decides: the tag of its body, a 304 when the request holds it.
fn tagged(headers: &HeaderMap, bytes: Vec<u8>) -> Response {
    let tag = tag_of(&bytes);
    not_modified(Some(&tag), headers).unwrap_or_else(|| answer(bytes, Some(tag)))
}

impl Refusal {
    /// The 401 answer.
    #[must_use]
    pub(crate) fn response(self) -> Response {
        let mut response = Response::new(Body::from(self.body()));
        *response.status_mut() = StatusCode::UNAUTHORIZED;
        let headers = response.headers_mut();
        // the headers of the main port are added to these: one allocation for all of them, not one per regrowth
        headers.reserve(8);
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(JSON));
        response
    }
}

impl ReadError {
    /// Go `helper.IsJSON`: the text before the first `;`, trimmed, equals `application/json` exactly: no case folding and
    /// no `+json` suffix.
    pub(crate) fn is_json(headers: &HeaderMap) -> bool {
        headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.split(';').next().unwrap_or_default().trim() == JSON)
    }

    /// The body of a route that semaphore's API layer reads before the handler does (`BindRawBody`): the size is looked at
    /// first, and an empty body needs no type.
    pub(crate) async fn read_raw(
        headers: &HeaderMap,
        body: Body,
        limit: u64,
    ) -> Result<Bytes, Self> {
        if declared_length(headers).is_some_and(|declared| declared > limit) {
            return Err(Self::TooLarge(limit));
        }
        let bytes = read_limited(body, limit).await?;
        if !bytes.is_empty() && !Self::is_json(headers) {
            return Err(Self::Unsupported);
        }
        Ok(bytes)
    }
}

/// The slot of a check and the flag sets it looks at.
///
/// The flag set itself (slot: its name), and for the merged public flag set every keyless flag set it merges (slot
/// `""`, which does not change with the members; semaphore `RefreshFlagSet("")`).
#[must_use]
fn names_of(snapshot: &Snapshot, set: Option<&Arc<FlagSetState>>) -> (String, Vec<String>) {
    let Some(set) = set else {
        return (String::new(), Vec::new());
    };
    if snapshot
        .public()
        .is_some_and(|public| Arc::ptr_eq(&public, set))
    {
        let keyless = snapshot
            .sets()
            .filter(|keyless| keyless.api_keys.is_empty())
            .map(|keyless| keyless.name.clone())
            .collect();
        return (String::new(), keyless);
    }
    (set.name.clone(), vec![set.name.clone()])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use semaffore_eval::SegmentStatus;
    use serde_json::json;

    fn meta(entries: impl IntoIterator<Item = (&'static str, Value)>) -> AnswerMetadata {
        let map: BTreeMap<String, Value> = entries
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v))
            .collect();
        AnswerMetadata::from_config(Some(&semaffore_config::Metadata::from(map)))
    }

    fn base_outcome(
        metadata: &AnswerMetadata,
        reason: Reason,
        value: Option<Value>,
    ) -> Outcome<'_> {
        Outcome {
            variation: Cow::Borrowed("on"),
            value: value.map(Cow::Owned),
            reason,
            error_code: None,
            no_key: None,
            cacheable: matches!(reason, Reason::Static | Reason::TargetingMatch),
            dynamic_segment: false,
            metadata,
            rule_name: None,
            rule_failures: Vec::new(),
            costly_rule: None,
            segment_status: SegmentStatus::None,
            track_events: true,
            version: None,
        }
    }

    fn parity_cases<'a>(
        plain_meta: &'a AnswerMetadata,
        cache_meta: &'a AnswerMetadata,
        empty_meta: &'a AnswerMetadata,
    ) -> Vec<(&'static str, Outcome<'a>)> {
        vec![
            (
                "static-plain",
                base_outcome(plain_meta, Reason::Static, Some(json!("v<1>&\u{2028}"))),
            ),
            (
                "targeting-override",
                Outcome {
                    rule_name: Some(Cow::Borrowed("vip")),
                    segment_status: SegmentStatus::Stale,
                    ..base_outcome(cache_meta, Reason::TargetingMatch, Some(json!(100.0)))
                },
            ),
            (
                "default-dynamic-drops-cacheable",
                Outcome {
                    cacheable: false,
                    dynamic_segment: true,
                    segment_status: SegmentStatus::StoreError,
                    ..base_outcome(cache_meta, Reason::Default, Some(json!(true)))
                },
            ),
            (
                "disabled",
                base_outcome(empty_meta, Reason::Disabled, Some(json!(true))),
            ),
            (
                "err-missing-key",
                Outcome {
                    error_code: Some(ErrorCode::TargetingKeyMissing),
                    no_key: Some(NoKey::Missing),
                    ..base_outcome(plain_meta, Reason::Error, None)
                },
            ),
            (
                "err-empty-bucketing-key",
                Outcome {
                    error_code: Some(ErrorCode::TargetingKeyMissing),
                    no_key: Some(NoKey::EmptyValue),
                    ..base_outcome(empty_meta, Reason::Error, None)
                },
            ),
            (
                "err-general",
                Outcome {
                    error_code: Some(ErrorCode::General),
                    ..base_outcome(empty_meta, Reason::Error, None)
                },
            ),
        ]
    }

    fn check_single_parity(key: &str, out: &Outcome<'_>, legacy_only: bool) {
        let metadata = Metadata {
            held: out.metadata,
            added: added(out, legacy_only, out.cacheable),
            drop_cacheable: out.dynamic_segment,
        };
        let value = (out.reason != Reason::Disabled)
            .then_some(out.value.as_deref())
            .flatten();
        let mut got = Vec::new();
        write_single_json(&mut got, key, out, &metadata);
        let mut want = gojson::to_vec(&Single {
            key,
            value,
            reason: ofrep_reason(out.reason),
            variant: &out.variation,
            metadata,
        })
        .expect("serde single");
        want.push(b'\n');
        assert_eq!(got, want, "single key={key} legacy_only={legacy_only}");
    }

    fn check_bulk_parity(outcomes: &[(&str, Outcome<'_>)], legacy_only: bool) {
        let advertised = sse::Advertised::new("https://relay.example/", Some(9));
        let stream = [advertised.of(None)];
        let stream_bytes = gojson::to_vec(&stream).expect("stream json");
        let mut want = gojson::to_vec(&Bulk {
            flags: Items {
                outcomes,
                legacy_only,
            },
            event_streams: Some(stream),
        })
        .expect("serde bulk");
        want.push(b'\n');

        let mut got = Vec::new();
        got.extend_from_slice(b"{\"flags\":[");
        for (idx, (key, out)) in outcomes.iter().enumerate() {
            if idx > 0 {
                got.push(b',');
            }
            write_bulk_item_json(&mut got, key, out, legacy_only);
        }
        finish_bulk_bytes(&mut got, Some(&stream_bytes));
        assert_eq!(got, want, "bulk legacy_only={legacy_only}");
    }

    #[test]
    fn direct_writers_match_serde_for_single_and_bulk() {
        let plain_meta = meta([("team", json!("core")), ("note", json!("a<b>&\u{2028}"))]);
        let cache_meta = meta([
            ("semaphore_cacheable", json!(false)),
            ("gofeatureflag_cacheable", json!(false)),
            ("evaluatedRuleName", json!("old-rule")),
            ("ignored", json!([1, 2])),
            ("z", json!("x\u{2029}y")),
        ]);
        let empty_meta = AnswerMetadata::default();
        let outcomes = parity_cases(&plain_meta, &cache_meta, &empty_meta);
        for legacy_only in [false, true] {
            for (key, out) in &outcomes {
                check_single_parity(key, out, legacy_only);
            }
            check_bulk_parity(&outcomes, legacy_only);
        }
    }
}
