//! The routes that the in-process providers poll: port of semaphore `internal/relay/handler/semaphore`
//! (`flag_change.go`, `flag_configuration.go`).
//!
//! Both are there only with `server.inProcessEvaluation`.

use crate::request::FlagConfigurationRequest;
use crate::server::MainRoute;
use crate::server::{FLAG_CHANGE, FLAG_CONFIGURATION};
use crate::{Admitted, JSON, Message, ReadError, auth::Refusal, json_body, matches_tag};
use crate::{EVALUATION_TAG, Refused};
use semaffore_core::ChangeBody;
use std::collections::BTreeMap;
use std::sync::Arc;
use utoipa_axum::router::UtoipaMethodRouter;
use utoipa_axum::routes;

use axum::Extension;
use axum::body::{Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use jiff::Timestamp;
use jiff::fmt::rfc2822;
use semaffore_core::{Attr, Configuration, SpanKind, Trace};
use serde::Serialize;

use crate::{request::decode_flag_list, server::AppState};

/// The largest body of a flag configuration request (semaphore `helper.MaxBodyBytes`).
const MAX_BODY_BYTES: u64 = 1 << 20;

/// A request that lists more names than this is answered on a blocking thread. The tag hashes every name of the list,
/// repeats included, as semaphore does, and a body within the limit holds a few hundred thousand of them.
const INLINE_NAMES: usize = 256;

#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
struct ConfigurationError {
    error_code: &'static str,
    error_details: String,
}

/// The body of a 500 of the flag configuration, for the `OpenAPI` document.
///
/// The refusal of every route, or the error of a flag set that can not be written.
///
/// # Examples
///
/// ```
/// use semaffore_http::ConfigurationFailure;
///
/// let internal = ConfigurationFailure::Internal { message: "Internal Server Error".to_owned() };
/// assert_eq!(serde_json::to_value(internal).ok(), Some(serde_json::json!({"message": "Internal Server Error"})));
/// ```
#[derive(Serialize, utoipa::ToSchema)]
#[schema(as = configurationFailure, description = "The request failed, or the flag configuration can not be written")]
#[serde(untagged)]
pub enum ConfigurationFailure {
    /// The request failed.
    Internal {
        /// What failed.
        message: String,
    },
    /// The flag configuration can not be written.
    Encoding {
        /// The code of the failure.
        #[serde(rename = "errorCode")]
        error_code: String,
        /// What failed.
        #[serde(rename = "errorDetails")]
        error_details: String,
    },
}

/// The shape of the flag configuration, for the `OpenAPI` document.
///
/// The relay writes it from bytes it has encoded once. A test holds it against a real answer.
///
/// # Examples
///
/// ```
/// use semaffore_http::FlagConfigurationAnswer;
/// use utoipa::ToSchema as _;
///
/// assert_eq!(FlagConfigurationAnswer::name(), "flagConfiguration");
/// ```
#[derive(utoipa::ToSchema)]
#[schema(as = flagConfiguration, description = "The flags and what the relay adds to the context")]
pub struct FlagConfigurationAnswer {
    /// The flags by name.
    pub flags: BTreeMap<String, ConfiguredFlag>,
    /// What the relay adds to every evaluation context.
    #[schema(rename = "evaluationContextEnrichment", value_type = Object, required = false)]
    pub evaluation_context_enrichment: Option<BTreeMap<String, String>>,
}

/// One flag of the flag configuration: its definition, of which these members are always or specially there.
///
/// # Examples
///
/// ```
/// use semaffore_http::ConfiguredFlag;
///
/// let flag = ConfiguredFlag { track_events: true, segments: None, requires_server_evaluation: None };
/// assert!(flag.track_events);
/// ```
#[derive(utoipa::ToSchema)]
#[schema(description = "The definition of a flag, with any other member of it")]
pub struct ConfiguredFlag {
    /// Whether the events of the flag are tracked.
    #[schema(rename = "trackEvents")]
    pub track_events: bool,
    /// The segments the flag uses, when it uses any.
    #[schema(nullable = false)]
    pub segments: Option<Vec<String>>,
    /// Whether only the relay can evaluate the flag; there with `segments`.
    #[schema(rename = "requiresServerEvaluation", nullable = false)]
    pub requires_server_evaluation: Option<bool>,
}

/// The 304 answer: the tag and nothing else.
fn not_modified(tag: &str) -> Response {
    let mut response = StatusCode::NOT_MODIFIED.into_response();
    set_tag(&mut response, tag);
    response
}

/// The 200 answer of a body that the flag set keeps.
fn stored(body: Arc<[u8]>, tag: &str) -> Response {
    let mut response = Response::new(Body::from(Bytes::from_owner(body)));
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(JSON));
    set_tag(&mut response, tag);
    response
}

fn set_tag(response: &mut Response, tag: &str) {
    if let Ok(tag) = HeaderValue::from_str(tag) {
        response.headers_mut().insert(header::ETAG, tag);
    }
}

fn internal_error() -> Response {
    json_body(
        StatusCode::INTERNAL_SERVER_ERROR,
        &Message {
            message: "Internal Server Error",
        },
    )
}

/// The flags a request lists, none for every flag; or the answer of a body that says no such thing.
async fn wanted(headers: &HeaderMap, body: Body) -> Result<Vec<String>, Response> {
    let invalid = |error: &ReadError| {
        json_body(
            StatusCode::BAD_REQUEST,
            &ConfigurationError {
                error_code: "INVALID_REQUEST",
                error_details: format!("impossible to read request body: {}", error.details()),
            },
        )
    };
    let bytes = match ReadError::read_raw(headers, body, MAX_BODY_BYTES).await {
        Ok(bytes) if bytes.is_empty() => return Ok(Vec::new()),
        Ok(bytes) => bytes,
        Err(error @ ReadError::TooLarge(_)) => {
            return Err(error.closing(json_body(
                StatusCode::PAYLOAD_TOO_LARGE,
                &Message {
                    message: "Request Entity Too Large",
                },
            )));
        }
        // `read_raw` looks at the type once the body is whole, so the connection stays
        Err(error @ (ReadError::Unsupported | ReadError::Bad)) => return Err(invalid(&error)),
        Err(error @ ReadError::Late) => return Err(error.closing(invalid(&error))),
    };
    decode_flag_list(&bytes).map_err(|_| invalid(&ReadError::Bad))
}

/// The value of `Last-Modified`.
fn http_date(at: Timestamp) -> Option<HeaderValue> {
    let text = rfc2822::DateTimePrinter::new()
        .timestamp_to_rfc9110_string(&at)
        .ok()?;
    HeaderValue::from_str(&text).ok()
}

/// The answer for the flags of `wanted`, and how many are in its body when it has one.
fn listed_answer(
    configuration: &Configuration,
    headers: &HeaderMap,
    wanted: &[String],
) -> (Response, Option<usize>) {
    let tag = configuration.tag(wanted);
    if matches_tag(headers, tag.as_bytes()) {
        return (not_modified(&tag), None);
    }
    let (body, listed) = configuration.body(wanted);
    (stored(body, &tag), Some(listed))
}

/// A hash of every flag of the flag set, and one of them all.
#[utoipa::path(
    get,
    path = FLAG_CHANGE,
    tag = EVALUATION_TAG,
    params(("If-None-Match" = Option<String>, Header, description = "The tag of the answer that the client holds")),
    responses(
        (status = 200, description = "The hashes", body = ChangeBody),
        (status = 304, description = "The client holds this answer"),
        (status = 401, description = "No key, or a wrong one", body = Refused),
        (status = 500, description = "Internal server error", body = Refused),
    ),
    security(("ApiKeyAuth" = []), ("XApiKeyAuth" = []), ()),
)]
async fn flag_change(State(state): State<AppState>, request: Request) -> Response {
    let (mut parts, _) = request.into_parts();
    let admitted = match Admitted::of(&mut parts.extensions, &parts.headers, &state.registry) {
        Ok(admitted) => admitted,
        Err(refusal) => return Refusal::response(refusal),
    };
    let Some(set) = &admitted.set else {
        return internal_error();
    };
    let in_process = &state.settings.in_process;
    let make = || {
        let (set, in_process) = (Arc::clone(set), in_process.clone());
        move || set.flag_change(in_process.as_deref())
    };
    let Ok(change) = set
        .flag_change_once(&state.settings.builds, in_process.as_deref(), make)
        .await
    else {
        return internal_error();
    };
    if matches_tag(&parts.headers, change.tag.as_bytes()) {
        return not_modified(&change.tag);
    }
    stored(Arc::clone(&change.body), &change.tag)
}
/// The flags that the request lists, in full.
#[utoipa::path(
    post,
    path = FLAG_CONFIGURATION,
    tag = EVALUATION_TAG,
    params(("If-None-Match" = Option<String>, Header, description = "The tag of the answer that the client holds")),
    request_body(content = FlagConfigurationRequest, content_type = "application/json"),
    responses(
        (status = 200, description = "The flag configuration", body = FlagConfigurationAnswer),
        (status = 304, description = "The client holds this answer"),
        (status = 400, description = "The request can not be read", body = ConfigurationError),
        (status = 401, description = "No key, or a wrong one", body = Refused),
        (status = 413, description = "The request body is over the limit", body = Refused),
        (status = 500, description = "Internal server error", body = ConfigurationFailure),
    ),
    security(("ApiKeyAuth" = []), ("XApiKeyAuth" = []), ()),
)]
async fn flag_configuration(
    State(state): State<AppState>,
    trace: Option<Extension<Trace>>,
    request: Request,
) -> Response {
    let (mut parts, body) = request.into_parts();
    // a caller with no key is refused with its body unread
    if let Err(refusal) = Admitted::of(&mut parts.extensions, &parts.headers, &state.registry) {
        return Refusal::response(refusal);
    }
    let mut span = trace
        .map_or_else(Trace::off, |Extension(trace)| trace)
        .child("flagConfiguration", SpanKind::Internal);
    let wanted = match wanted(&parts.headers, body).await {
        Ok(wanted) => wanted,
        Err(answer) => return answer,
    };
    // looked up again after the body, which can take long to arrive: a reload may have taken the key away (semaphore
    // looks it up there)
    // the date is taken here too, so that no count of the snapshot is held while the answer is made
    let (admitted, modified) = {
        let snapshot = state.registry.peek();
        let admitted = match Admitted::check(&snapshot, &parts.headers) {
            Ok(admitted) => admitted,
            Err(refusal) => return Refusal::response(refusal),
        };
        let modified = admitted
            .set
            .as_deref()
            .and_then(|set| snapshot.modified_of(set));
        (admitted, modified)
    };
    let (Some(set), Some(shown)) = (&admitted.set, &state.settings.in_process) else {
        return internal_error();
    };
    let make = || {
        let (set, shown) = (Arc::clone(set), Arc::clone(shown));
        move || set.flag_configuration(&shown)
    };
    let Ok(configuration) = set
        .flag_configuration_once(&state.settings.builds, shown, make)
        .await
    else {
        return json_body(
            StatusCode::INTERNAL_SERVER_ERROR,
            &ConfigurationError {
                error_code: "RETRIEVING_FLAGS_ERROR",
                error_details: "impossible to encode the flag configuration".to_owned(),
            },
        );
    };
    let long = wanted.len() > INLINE_NAMES;
    let headers = parts.headers;
    let answer = move || listed_answer(&configuration, &headers, &wanted);
    let answered = if long {
        tokio::task::spawn_blocking(answer).await
    } else {
        Ok(answer())
    };
    let Ok((mut response, listed)) = answered else {
        return internal_error();
    };
    if let Some(listed) = listed {
        span.set(
            "flagConfiguration.configurationSize",
            Attr::Int(i64::try_from(listed).unwrap_or(i64::MAX)),
        );
    }
    if let Some(date) = modified.and_then(http_date) {
        response.headers_mut().insert(header::LAST_MODIFIED, date);
    }
    response
}

impl MainRoute {
    /// The route of the hashes of the flags.
    pub(crate) fn flag_change_route() -> UtoipaMethodRouter<AppState> {
        routes!(flag_change)
    }

    /// The route of the flag configuration.
    pub(crate) fn flag_configuration_route() -> UtoipaMethodRouter<AppState> {
        routes!(flag_configuration)
    }
}
