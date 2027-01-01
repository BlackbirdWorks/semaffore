//! The routers of the client API and of the ops listener.

use super::awaits_snapshots;
use super::settings::ConnectionsInfo;
use super::settings::Settings;
use super::settings::awaits_stores;
use super::{__path_health, __path_livez};
use super::{
    AppState, MainService, ProbeBody, has_body, health, livez, not_found, panic_response,
    plain_segments, probe,
};
use crate::CloseUnread;
use crate::EVALUATE_ONE;
use crate::StreamInfo;
use crate::cleanpath::clean_path;
use crate::collect::COLLECT;
use crate::config_info::ConfigInfo;
use crate::config_info::config_info;
use crate::ofrep;
use crate::otel_info::OpenTelemetryInfo;
use crate::sse;
use crate::streams::StreamGate;
use crate::tls::ListenerInfo;
use crate::ws;
use axum::Router;
use axum::extract::Request;
use axum::extract::State;
use axum::http::HeaderName;
use axum::http::HeaderValue;
use axum::http::Method;
use axum::http::StatusCode;
use axum::http::header;
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use futures_util::FutureExt;
use semaffore_core::Readiness;
use semaffore_core::RuleStats;
use semaffore_stream::limiter::Transport;
use serde::Serialize;
use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use utoipa::ToSchema;
use utoipa::openapi::InfoBuilder;
use utoipa::openapi::LicenseBuilder;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::router::UtoipaMethodRouter;
use utoipa_axum::routes;

/// The readiness probe.
#[utoipa::path(get, path = "/readyz", responses(
    (status = 200, description = "Ready", body = ProbeBody),
    (status = 503, description = "Not ready", body = ProbeBody),
))]
pub(super) async fn readyz(State(state): State<AppState>) -> Response {
    let snapshot = state.registry.load();
    let (stores, snapshots) = (&state.settings.store_wait, &state.settings.snapshot_wait);
    let readiness = match state.status.readiness() {
        Readiness::Ready(_) if stores.holds(|| awaits_stores(&snapshot)) => {
            Readiness::NotReady("waiting-for-segment-stores")
        }
        Readiness::Ready(_) if snapshots.holds(|| awaits_snapshots(&state, &snapshot)) => {
            Readiness::NotReady("waiting-for-snapshot-segments")
        }
        other @ (Readiness::Ready(_) | Readiness::NotReady(_)) => other,
    };
    match readiness {
        Readiness::Ready(word) => probe(
            StatusCode::OK,
            &ProbeBody {
                ok: true,
                state: Some(word),
                reason: None,
            },
        ),
        Readiness::NotReady(reason) => probe(
            StatusCode::SERVICE_UNAVAILABLE,
            &ProbeBody {
                ok: false,
                state: None,
                reason: Some(reason),
            },
        ),
    }
}

/// The startup probe.
#[utoipa::path(get, path = "/startupz", responses(
    (status = 200, description = "Started", body = ProbeBody),
    (status = 503, description = "Starting", body = ProbeBody),
))]
pub(super) async fn startupz(State(state): State<AppState>) -> Response {
    if state.status.started() {
        probe(
            StatusCode::OK,
            &ProbeBody {
                ok: true,
                state: None,
                reason: None,
            },
        )
    } else {
        probe(
            StatusCode::SERVICE_UNAVAILABLE,
            &ProbeBody {
                ok: false,
                state: None,
                reason: Some(if state.status.is_waiting() {
                    "waiting-for-connections"
                } else {
                    "starting"
                }),
            },
        )
    }
}

pub(super) async fn fallback(request: Request) -> Response {
    // semaphore sends a 404 to a HEAD request with no `Content-Type` and no body
    let mut response = if request.method() == Method::HEAD {
        StatusCode::NOT_FOUND.into_response()
    } else {
        not_found()
    };
    // nothing reads the body of a request for no route
    if has_body(&request) {
        response.extensions_mut().insert(CloseUnread);
    }
    response
}

/// The route template of the bulk evaluation.
pub const EVALUATE_BULK: &str = "/ofrep/v1/evaluate/flags";

/// The route of the hashes that tell a client that a flag changed.
pub const FLAG_CHANGE: &str = "/v1/flag/change";

/// The route of the flag configuration, which the in-process providers read.
pub const FLAG_CONFIGURATION: &str = "/v1/flag/configuration";

/// Whether `path` is one of [`EVALUATE_BULK`], [`EVALUATE_ONE`] and [`COLLECT`], as the router matches them. Every
/// evaluation pays this check, so it does not walk the templates as [`route_template`] does.
pub(super) fn is_keyed_path(path: &str) -> bool {
    path.strip_prefix(EVALUATE_BULK).is_some_and(|rest| {
        rest.is_empty()
            || rest
                .strip_prefix('/')
                .is_some_and(|key| !key.is_empty() && !key.contains('/'))
    })
}

/// A route of the main port.
///
/// [`router`] serves the routes of [`MainRoute::ALL`] and no other; those of the in-process providers
/// ([`MainRoute::Collect`], [`MainRoute::FlagChange`], [`MainRoute::FlagConfiguration`]) only when
/// [`Settings::in_process`] is set.
///
/// ```
/// use semaffore_http::{EVALUATE_BULK, MainRoute};
///
/// assert_eq!(MainRoute::EvaluateBulk.path(), EVALUATE_BULK);
/// assert!(MainRoute::ALL.contains(&MainRoute::EvaluateBulk));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MainRoute {
    /// The evaluation of one flag.
    EvaluateOne,
    /// The evaluation of the flags of a flag set.
    EvaluateBulk,
    /// The data collector.
    Collect,
    /// The hashes of the flags.
    FlagChange,
    /// The flags in full, for the in-process providers.
    FlagConfiguration,
    /// The health answer.
    Health,
    /// The liveness probe.
    Livez,
    /// The readiness probe.
    Readyz,
    /// The startup probe.
    Startupz,
}

impl MainRoute {
    /// Every route of the main port.
    pub const ALL: [Self; 9] = [
        Self::EvaluateOne,
        Self::EvaluateBulk,
        Self::Collect,
        Self::FlagChange,
        Self::FlagConfiguration,
        Self::Health,
        Self::Livez,
        Self::Readyz,
        Self::Startupz,
    ];

    /// The path the router matches. A caller names the routes of the main port with it: in the rules of a proxy, or for
    /// a layer of its own on some of them.
    ///
    /// # Examples
    ///
    /// ```
    /// use semaffore_http::MainRoute;
    ///
    /// assert_eq!(MainRoute::Livez.path(), "/livez");
    /// ```
    #[must_use]
    pub const fn path(self) -> &'static str {
        match self {
            Self::EvaluateOne => EVALUATE_ONE,
            Self::EvaluateBulk => EVALUATE_BULK,
            Self::Collect => COLLECT,
            Self::FlagChange => FLAG_CHANGE,
            Self::FlagConfiguration => FLAG_CONFIGURATION,
            Self::Health => "/health",
            Self::Livez => "/livez",
            Self::Readyz => "/readyz",
            Self::Startupz => "/startupz",
        }
    }

    /// Is it a GO Feature Flag route of the providers that evaluate in process, not one of OFREP or a probe?
    pub(super) const fn is_in_process(self) -> bool {
        matches!(
            self,
            Self::Collect | Self::FlagChange | Self::FlagConfiguration
        )
    }

    /// [`route_template`] of a path as it arrived, for a layer that runs ahead of the rewrite.
    pub(crate) fn template_as_sent(method: &Method, path: &str) -> Option<&'static str> {
        route_template(method, &plain_segments(&clean_path(path)))
    }

    /// The handler of the route, with what the `OpenAPI` document says of it.
    pub(super) fn handler(self) -> UtoipaMethodRouter<AppState> {
        match self {
            Self::EvaluateOne => routes!(ofrep::evaluate_one),
            Self::EvaluateBulk => routes!(ofrep::evaluate_bulk),
            Self::Collect => Self::collect_route(),
            Self::FlagChange => Self::flag_change_route(),
            Self::FlagConfiguration => Self::flag_configuration_route(),
            Self::Health => routes!(health),
            Self::Livez => routes!(livez),
            Self::Readyz => routes!(readyz),
            Self::Startupz => routes!(startupz),
        }
    }
}

/// The route template that answers a method and a path (none: the fallback answers).
#[must_use]
pub fn route_template(method: &Method, path: &str) -> Option<&'static str> {
    let matches = |template: &str| {
        let mut want = template.split('/');
        let mut have = path.split('/');
        loop {
            match (want.next(), have.next()) {
                (None, None) => return true,
                (Some(w), Some(h)) if w.starts_with('{') => {
                    if h.is_empty() {
                        return false;
                    }
                }
                (Some(w), Some(h)) if w == h => {}
                _ => return false,
            }
        }
    };
    [EVALUATE_ONE, EVALUATE_BULK, COLLECT]
        .into_iter()
        .find(|template| method == Method::POST && matches(template))
        .or_else(|| match (method, path) {
            (&Method::GET | &Method::HEAD, FLAG_CHANGE) => Some(FLAG_CHANGE),
            (&Method::POST, FLAG_CONFIGURATION) => Some(FLAG_CONFIGURATION),
            (&Method::GET | &Method::HEAD, _) => [sse::SSE_PATH, ws::WS_PATH]
                .into_iter()
                .find(|stream| *stream == path),
            _ => None,
        })
}

/// The routes of the main port in one configuration, and what the `OpenAPI` document says of them: a route is added with
/// its `#[utoipa::path]` alone.
///
/// # Examples
///
/// ```
/// let (_router, document) = semaffore_http::main_api(true, false, false);
///
/// assert!(document.paths.paths.contains_key("/v1/flag/configuration"));
/// assert!(!document.paths.paths.contains_key("/stream/v1/sse/flag/change"));
/// ```
pub fn main_api(
    in_process: bool,
    sse: bool,
    websocket: bool,
) -> (Router<AppState>, utoipa::openapi::OpenApi) {
    let streams = [
        sse.then(MainRoute::sse_route),
        websocket.then(MainRoute::websocket_route),
    ];
    MainRoute::ALL
        .into_iter()
        .filter(|route| in_process || !route.is_in_process())
        .map(MainRoute::handler)
        .chain(streams.into_iter().flatten())
        .fold(OpenApiRouter::new(), |api, (schemas, paths, route)| {
            api.routes((schemas, paths, route.fallback(fallback)))
        })
        .split_for_parts()
}

/// The document of the ops port: its own routes, and the routes of the main port as `settings` turns them on.
///
/// # Examples
///
/// ```
/// use semaffore_http::{Settings, api_document};
///
/// let document = api_document(&Settings::default());
///
/// assert!(document.paths.paths.contains_key("/info"));
/// assert!(document.paths.paths.contains_key("/ofrep/v1/evaluate/flags"));
/// ```
#[must_use]
pub fn api_document(settings: &Settings) -> utoipa::openapi::OpenApi {
    let mut document = ops_api(&settings.version).1;
    let streams = settings.streams.is_some();
    let client = main_api(
        settings.in_process.is_some(),
        streams && settings.sse.is_some(),
        streams && settings.ws.is_some(),
    )
    .1;
    let docs = settings.api_docs.clone().unwrap_or_default();
    docs.add_client_routes(&mut document, client);
    document
}

/// The service of the main port.
pub fn router(state: AppState) -> MainService<Router> {
    if let Some(ledger) = &state.settings.usage {
        state.registry.count_into(Arc::clone(ledger));
    }
    let keys = state.clone();
    let settings = &state.settings;
    let limiter = settings.streams.clone();
    let sse = settings.sse.clone().filter(|_| limiter.is_some());
    let ws = settings.ws.clone().filter(|_| limiter.is_some());
    let in_process = state.settings.in_process.is_some();
    let (routes, _) = main_api(in_process, sse.is_some(), ws.is_some());
    // a stream that is off has no route, and the gate does not know its path
    let mut streams = Vec::new();
    let debug = ws
        .as_ref()
        .map(|ws| ws.debug)
        .or_else(|| sse.as_ref().map(|sse| sse.debug))
        .unwrap_or_default();
    if sse.is_some() {
        streams.push((sse::SSE_PATH, Transport::Sse));
    }
    if ws.is_some() {
        streams.push((ws::WS_PATH, Transport::WebSocket));
    }
    let service = MainService::keyed(routes.fallback(fallback).with_state(state), &keys);
    match limiter.filter(|_| !streams.is_empty()) {
        Some(limiter) => {
            let gate = StreamGate::new(streams, limiter);
            service.with_streams(&keys, gate.with_debug(debug))
        }
        None => service,
    }
}

pub(super) const REFUSED_CROSS_SITE: &str = "{\"message\":\"Cross-site requests are refused: open this address directly in the browser (not from a link of another site) or call it with curl\"}\n";

/// Refuses a request that the browser marks as sent by a page of another site (semaphore `RefuseCrossSite`).
pub(super) async fn refuse_cross_site(request: Request, next: Next) -> Response {
    let cross = request
        .headers()
        .get_all("sec-fetch-site")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|line| line.split(','))
        .any(|item| item.trim().eq_ignore_ascii_case("cross-site"));
    if cross {
        let mut response = (StatusCode::FORBIDDEN, REFUSED_CROSS_SITE).into_response();
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        return response;
    }
    next.run(request).await
}

/// The answer for a caught panic.
pub(super) fn panicked(payload: Box<dyn std::any::Any + Send>) -> Response {
    semaffore_core::discard_panic(payload);
    panic_response()
}

/// The panic catch of the ops port, as on the main port: a handler that panics is answered with 500 and the process keeps
/// serving.
pub(super) async fn ops_panic_catch(request: Request, next: Next) -> Response {
    AssertUnwindSafe(next.run(request))
        .catch_unwind()
        .await
        .unwrap_or_else(panicked)
}

/// Version and `nosniff` headers of the ops port (no CORS, no `Vary`: the ops routes need no key).
pub(super) async fn ops_headers_layer(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    // axum adds `Allow` to a wrong-method answer; semaphore answers 404 there and sends none
    headers.remove(header::ALLOW);
    headers.insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    let version = state
        .settings
        .version_header
        .then(|| HeaderValue::from_str(&state.settings.version).ok())
        .flatten();
    if let Some(version) = version {
        headers.insert(
            HeaderName::from_static("x-semaphore-version"),
            version.clone(),
        );
        headers.insert(HeaderName::from_static("x-gofeatureflag-version"), version);
    }
    response
}

/// What `/info` says: semaphore `model.InfoResponse`. `cacheRefresh`, `flagsets`, `config`, `openTelemetry` and
/// `listeners`; and, of this relay alone, the counts of the change streams, `connections` and `modes`.
#[derive(Serialize, ToSchema)]
pub(super) struct Info<'a> {
    #[serde(rename = "cacheRefresh")]
    pub(super) cache_refresh: String,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) flagsets: BTreeMap<String, String>,
    /// Not in semaphore: the content digest of each flag set served, the same on every relay that serves the same
    /// content.
    #[serde(rename = "flagsetDigests", skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) flagset_digests: BTreeMap<String, String>,
    pub(super) config: ConfigInfo,
    #[serde(rename = "openTelemetry", skip_serializing_if = "Option::is_none")]
    pub(super) open_telemetry: Option<&'a OpenTelemetryInfo>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) listeners: Vec<ListenerInfo>,
    /// Not in semaphore, whose stream counts are in its Prometheus metrics alone.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) streams: Option<StreamInfo>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(super) connections: Vec<ConnectionsInfo>,
    /// Not in semaphore: the rules that failed or were costly. Left out while there is none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) rules: Option<RulesInfo>,
    /// Not in semaphore: which optional groups of routes of the main port are served.
    pub(super) modes: ModesInfo,
    /// Not in semaphore: what was published, so an operator sees that a pass with nothing changed publishes nothing.
    publications: PublicationsInfo,
    /// Not in semaphore: the distinct query texts held parsed, over every flag set.
    #[serde(rename = "heldQueryTexts")]
    held_query_texts: usize,
}

/// The modes that are on; OFREP, the health and the probes are served whatever these say.
#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(super) struct ModesInfo {
    pub(super) in_process_evaluation: bool,
    pub(super) streams: StreamModes,
}

/// The two change streams, in the shape of `server.streams`.
#[derive(Serialize, ToSchema)]
pub(super) struct StreamModes {
    pub(super) sse: StreamMode,
    pub(super) websocket: StreamMode,
}

#[derive(Serialize, ToSchema)]
pub(super) struct StreamMode {
    pub(super) enabled: bool,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(super) struct PublicationsInfo {
    pub(super) snapshots: u64,
    pub(super) sets_rebuilt: u64,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub(super) struct RulesInfo {
    pub(super) failures: u64,
    pub(super) over_budget: u64,
    pub(super) most_steps: u64,
    pub(super) most_nodes: u64,
}

pub(super) fn rules_info(stats: RuleStats) -> Option<RulesInfo> {
    (stats != RuleStats::default()).then_some(RulesInfo {
        failures: stats.failures,
        over_budget: stats.over_budget,
        most_steps: stats.most_steps,
        most_nodes: stats.most_nodes,
    })
}

/// The zero time semaphore sends for `cacheRefresh` when no flag set has loaded.
pub(super) const NEVER: &str = "0001-01-01T00:00:00Z";

/// What the relay has loaded and how it runs.
// unlike the probes it sends no `Cache-Control`, as semaphore does not
#[utoipa::path(get, path = "/info", responses((status = 200, description = "What the relay serves", body = Info)))]
pub(super) async fn info(State(state): State<AppState>) -> Response {
    let snapshot = state.registry.load();
    let publications = state.registry.publications();
    let modified = snapshot.modified();
    let body = Info {
        cache_refresh: modified
            .values()
            .max()
            .map_or_else(|| NEVER.to_owned(), ToString::to_string),
        flagsets: modified
            .iter()
            .map(|(name, at)| (name.clone(), at.to_string()))
            .collect(),
        flagset_digests: snapshot
            .sets()
            .map(|set| (set.name.clone(), set.content_digest()))
            .collect(),
        config: config_info(&state.status, &snapshot, state.clock.now()),
        open_telemetry: state.settings.open_telemetry.as_deref(),
        listeners: state.settings.certificates.snapshot(),
        streams: state.settings.streams.as_deref().map(|limiter| {
            let sse = state.settings.sse.as_ref();
            let ws = state.settings.ws.as_ref();
            StreamInfo::of(
                limiter,
                sse.map(|sse| &*sse.hub),
                ws.map(|ws| &*ws.broadcaster),
            )
        }),
        connections: state.settings.connections.limited(),
        rules: rules_info(state.registry.rule_failure_log().stats()),
        modes: ModesInfo {
            in_process_evaluation: state.settings.in_process.is_some(),
            streams: StreamModes {
                sse: StreamMode {
                    enabled: state.settings.streams.is_some() && state.settings.sse.is_some(),
                },
                websocket: StreamMode {
                    enabled: state.settings.streams.is_some() && state.settings.ws.is_some(),
                },
            },
        },
        publications: PublicationsInfo {
            snapshots: publications.snapshots,
            sets_rebuilt: publications.sets_rebuilt,
        },
        held_query_texts: state.status.held_query_texts(),
    };
    let mut bytes = serde_json::to_vec(&body).unwrap_or_default();
    bytes.push(b'\n');
    let mut response = (StatusCode::OK, bytes).into_response();
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

/// The routes of the ops port and the `OpenAPI` document of them: a route is added with its `#[utoipa::path]` alone, so
/// that the document lists what is served.
///
/// # Examples
///
/// ```
/// let (_router, document) = semaffore_http::ops_api("v1");
///
/// assert_eq!(document.info.version, "v1");
/// assert!(!document.paths.paths.contains_key("/ofrep/v1/evaluate/flags"));
/// ```
pub fn ops_api(version: &str) -> (Router<AppState>, utoipa::openapi::OpenApi) {
    let (schemas, paths, route) = routes!(info);
    let mut api = OpenApiRouter::new().routes((schemas, paths, route.fallback(fallback)));
    for (schemas, paths, route) in [
        routes!(health),
        routes!(livez),
        routes!(readyz),
        routes!(startupz),
    ] {
        api = api.routes((schemas, paths, route.fallback(fallback)));
    }
    let (routes, mut document) = api.split_for_parts();
    document.info = InfoBuilder::new()
        .title("Semaffore relay proxy endpoints")
        .version(version)
        .license(Some(LicenseBuilder::new().name("MIT").build()))
        .build();
    (routes, document)
}
