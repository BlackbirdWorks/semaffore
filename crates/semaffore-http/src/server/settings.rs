//! [`Settings`] of the HTTP surface.

use super::{AppState, DEFAULT_MAX_BODY_BYTES};
use crate::collect;
use crate::docs::ApiDocs;
use crate::listen::Connections;
use crate::otel_info::OpenTelemetryInfo;
use crate::spanattr::SpanEntries;
use crate::sse;
use crate::tls::CertRegistry;
use crate::ws;
use semaffore_core::Builds;
use semaffore_core::ConfigCheck;
use semaffore_core::Elapsed;
use semaffore_core::EventIntake;
use semaffore_core::InProcess;
use semaffore_core::Monotonic;
use semaffore_core::Snapshot;
use semaffore_stream::limiter::Limiter;
use semaffore_usage::UsageLedger;
use serde::Serialize;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;
use utoipa::ToSchema;

/// A wait of `/readyz` for the segments: for the first dial of their stores (semaphore `segments.waitForStores`), or
/// for the snapshot segments that the in-process providers are given.
///
/// Only what the served flag sets need is waited for. The wait ends for good once nothing is waited for, or the bound
/// of the start has passed.
pub struct StoreWait {
    /// The clock and the time of it at which the wait ends; none when there is no wait.
    pub(super) until: Option<(Arc<dyn Elapsed>, Duration)>,
    pub(super) over: AtomicBool,
    /// Whether the log says that the relay waits.
    pub(super) told: AtomicBool,
}

impl std::fmt::Debug for StoreWait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreWait")
            .field("over", &self.over)
            .finish_non_exhaustive()
    }
}

impl StoreWait {
    /// A wait of at most `limit`, the start bound (`startTimeout`), from the present time of `clock`.
    #[must_use]
    pub fn new(limit: Duration, clock: Arc<dyn Elapsed>) -> Self {
        let until = clock.elapsed().saturating_add(limit);
        Self {
            until: Some((clock, until)),
            over: AtomicBool::new(false),
            told: AtomicBool::new(false),
        }
    }

    /// No wait.
    #[must_use]
    pub fn off() -> Self {
        Self {
            until: None,
            over: AtomicBool::new(true),
            told: AtomicBool::new(false),
        }
    }

    /// Does the wait go on? It does while `waited` says so, in time; once it does not, it is over for good.
    pub(super) fn holds(&self, waited: impl FnOnce() -> bool) -> bool {
        if self.over.load(Ordering::Acquire) {
            return false;
        }
        let in_time = self
            .until
            .as_ref()
            .is_some_and(|(clock, until)| clock.elapsed() < *until);
        let waited = in_time && waited();
        if !waited {
            self.over.store(true, Ordering::Release);
        }
        waited
    }
}

/// Has a segment store that the served flag sets need no outcome of its first dial yet?
pub(super) fn awaits_stores(snapshot: &Snapshot) -> bool {
    // the public flag set serves the segments of keyless sets, which are among these
    snapshot
        .sets()
        .filter_map(|set| set.segments.as_ref())
        .any(|handle| handle.0.awaiting_first_dial())
}

/// Does a flag that the in-process providers read wait for the first load of its snapshot segments? It only counts:
/// a probe makes no configuration, which is made by the first client that asks for it.
pub(super) fn awaits_snapshots(state: &AppState, snapshot: &Snapshot) -> bool {
    state.settings.in_process.is_some()
        && {
            let awaited: usize = snapshot.sets().map(|set| set.awaited_snapshots()).sum();
            if awaited > 0
                && !state
                    .settings
                    .snapshot_wait
                    .told
                    .swap(true, Ordering::AcqRel)
            {
                // the count alone, as semaphore writes it
                tracing::info!(
                    snapshotSegments = awaited,
                    "the relay is not ready until the snapshot segments that in-process clients are served are loaded"
                );
            }
            awaited > 0
        }
}

/// The clock of the `latency` of the access log.
#[derive(Clone)]
pub struct AccessClock(pub Arc<dyn Elapsed>);

impl std::fmt::Debug for AccessClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AccessClock")
    }
}

impl Default for AccessClock {
    fn default() -> Self {
        Self(Arc::new(Monotonic::start()))
    }
}

/// The settings of the server.
#[derive(Debug, Clone)]
pub struct Settings {
    /// Largest request body of an evaluation (`server.evaluation.maxBodySize`).
    pub max_body_bytes: u64,
    /// Whether a client may move the clock of its evaluation (`server.allowContextDateTime`, default on).
    pub allow_context_date_time: bool,
    /// Whether the version headers are sent (`server.versionHeader`, default on).
    pub version_header: bool,
    /// The version the headers carry.
    pub version: String,
    /// Keeps `semaphore_cacheable` and `semaphore_defaultRule` out of the metadata (`evaluation.disableSemaphoreMetadata`).
    pub disable_semaphore_metadata: bool,
    /// The configured `evaluation.contextEnrichment` with `evaluation.environment` under `env`: merged into the
    /// attributes of every evaluation context, winning over a request attribute of the same name (Go
    /// `flagdef.NewEnrichedContext`).
    pub context_enrichment: Arc<serde_json::Map<String, serde_json::Value>>,
    /// Where the answers are counted for the usage exporters; none when no exporter is configured.
    pub usage: Option<Arc<UsageLedger>>,
    /// The check that a bulk evaluation behind the relay asks for (`server.configSync`); none: no request waits.
    pub config_check: Option<Arc<dyn ConfigCheck>>,
    /// What `/info` says of the certificate of each TLS listener; empty when no listener serves TLS.
    pub certificates: Arc<CertRegistry>,
    /// What `/info` says of OpenTelemetry; none: the field is left out.
    pub open_telemetry: Option<Arc<OpenTelemetryInfo>>,
    /// What `observability.tracing.spanAttributes` adds to the evaluation spans.
    pub span_entries: Arc<SpanEntries>,
    /// Whether `/readyz` still waits for the segment stores.
    pub store_wait: Arc<StoreWait>,
    /// Whether `/readyz` still waits for the snapshot segments that the flag configuration needs; it is asked only with
    /// [`Self::in_process`].
    pub snapshot_wait: Arc<StoreWait>,
    /// The limits of a request of the data collector (`server.collector`).
    pub collector: collect::CollectLimits,
    /// The bytes that the bodies of the data collector hold, all requests together.
    pub collector_budget: Arc<collect::Budget>,
    /// Where the events of the data collector go; the default has no exporter of events.
    pub events: Arc<EventIntake>,
    /// The cap on open change streams, when the relay serves streams: `/info` shows its counts.
    pub streams: Option<Arc<Limiter>>,
    /// The route of the change stream over SSE, with [`Self::streams`]; none: the route is not there.
    pub sse: Option<sse::SseSettings>,
    /// The routes of the change stream over WebSocket, with [`Self::streams`]; none: they are not served.
    pub ws: Option<ws::WsSettings>,
    /// What bulk answers say of the change stream (`server.streams.sse.publicUrl`); none: nothing is advertised.
    pub event_stream: Option<Arc<sse::Advertised>>,
    /// The connections of each listener; `/info` says those of a listener with a limit
    /// (`server.listeners[].maxConnections`).
    pub connections: ListenerConnections,
    /// What the flag configuration shows of `evaluation.contextEnrichment` (without the environment), and the bounds of
    /// the segments it holds; none: the routes of the in-process providers, the data collector among them, are not
    /// there (`server.inProcessEvaluation`, default off).
    pub in_process: Option<Arc<InProcess>>,
    /// The owner of the builds of the flag change and flag configuration answers, which run beside the requests: the
    /// stop of the relay waits for them.
    pub builds: Builds,
    /// The clock of the `latency` of the access log.
    pub access_clock: AccessClock,
    /// The `OpenAPI` document and its page on the ops port (`server.ops.swagger`); none: not served.
    pub api_docs: Option<ApiDocs>,
}

/// The connections of the listeners, by role.
#[derive(Debug, Clone, Default)]
pub struct ListenerConnections {
    /// The client API listener.
    pub api: Arc<Connections>,
    /// The ops listener.
    pub ops: Arc<Connections>,
}

impl ListenerConnections {
    /// What `/info` says: the listeners that have a limit, so an answer without one is the answer of semaphore.
    pub(super) fn limited(&self) -> Vec<ConnectionsInfo> {
        [("api", &self.api), ("ops", &self.ops)]
            .into_iter()
            .filter_map(|(name, connections)| {
                Some(ConnectionsInfo {
                    name,
                    open: connections.open(),
                    max: connections.max()?,
                })
            })
            .collect()
    }
}

/// One listener in `connections` of `/info`.
#[derive(Serialize, ToSchema)]
pub(super) struct ConnectionsInfo {
    pub(super) name: &'static str,
    pub(super) open: usize,
    #[schema(value_type = usize, minimum = 1)]
    pub(super) max: NonZeroUsize,
}

/// The version this binary reports (`--version`, the version header). A release build sets `SEMAFFORE_VERSION` from the
/// tag (without the `v`); every other build reports the workspace version of `Cargo.toml`.
pub const VERSION: &str = match option_env!("SEMAFFORE_VERSION") {
    Some(version) => version,
    None => env!("CARGO_PKG_VERSION"),
};

impl Default for Settings {
    fn default() -> Self {
        Self {
            max_body_bytes: DEFAULT_MAX_BODY_BYTES,
            allow_context_date_time: true,
            version_header: true,
            version: format!("v{VERSION}"),
            disable_semaphore_metadata: false,
            context_enrichment: Arc::default(),
            usage: None,
            config_check: None,
            certificates: Arc::new(CertRegistry::default()),
            open_telemetry: None,
            span_entries: Arc::new(SpanEntries::default()),
            store_wait: Arc::new(StoreWait::off()),
            snapshot_wait: Arc::new(StoreWait::off()),
            collector: collect::CollectLimits::default(),
            collector_budget: Arc::default(),
            events: Arc::new(EventIntake::default()),
            streams: None,
            sse: None,
            ws: None,
            event_stream: None,
            connections: ListenerConnections::default(),
            in_process: None,
            builds: Builds::default(),
            access_clock: AccessClock::default(),
            api_docs: None,
        }
    }
}
