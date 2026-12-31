//! The [`Settings`] that the bootstrap file gives.

use super::{ListenerConnections, Settings, StoreWait};
use crate::collect::CollectLimits;
use crate::docs::ApiDocs;
use crate::listen::Connections;
use crate::spanattr::SpanEntries;
use semaffore_config::{Bootstrap, PublicUrl, Role};
use semaffore_core::{Elapsed, InProcess, InlineLimits, ShownEnrichment};
use semaffore_usage::UsageLedger;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;

/// A bootstrap file that the settings of the server cannot be made from. The text names no key and no value.
///
/// ```
/// let text = semaffore_http::SettingsError::Enrichment.to_string();
/// assert_eq!(text, "evaluation.contextEnrichment: a value cannot be used as an attribute");
/// ```
#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum SettingsError {
    /// A value of `evaluation.contextEnrichment` that JSON cannot hold.
    #[error("evaluation.contextEnrichment: a value cannot be used as an attribute")]
    Enrichment,
}

type Attributes = serde_json::Map<String, serde_json::Value>;

impl Settings {
    /// The settings of the HTTP surface from the bootstrap file. `start_bound` is where a wait of the readiness ends, as `clock` tells it.
    ///
    /// # Errors
    /// [`SettingsError::Enrichment`] for an enrichment value that JSON cannot hold.
    ///
    /// ```
    /// use std::sync::Arc;
    /// use std::time::Duration;
    /// use semaffore_config::Bootstrap;
    /// use semaffore_core::Monotonic;
    /// use semaffore_http::Settings;
    ///
    /// let text = "version: 2\nserver: {versionHeader: false}\nconnections: {fs: {type: file, path: .}}\nflags: {sources: [{connection: fs, key: a.json}]}\n";
    /// let bootstrap = Bootstrap::from_yaml_with(text, &Default::default())?;
    /// let settings = Settings::from_bootstrap(
    ///     &bootstrap,
    ///     None,
    ///     Duration::from_secs(60),
    ///     Arc::new(Monotonic::start()),
    /// )?;
    /// assert!(!settings.version_header);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn from_bootstrap(
        bootstrap: &Bootstrap,
        usage: Option<Arc<UsageLedger>>,
        start_bound: Duration,
        clock: Arc<dyn Elapsed>,
    ) -> Result<Self, SettingsError> {
        let server = &bootstrap.server;
        let defaults = Self::default();
        Ok(Self {
            max_body_bytes: server
                .evaluation
                .and_then(|e| e.max_body_size)
                .map_or(defaults.max_body_bytes, semaffore_config::ByteSize::bytes),
            allow_context_date_time: server.allow_context_date_time.unwrap_or(true),
            version_header: server.version_header.unwrap_or(true),
            disable_semaphore_metadata: bootstrap.evaluation.disable_semaphore_metadata,
            context_enrichment: Arc::new(enrichment_of(&bootstrap.evaluation)?),
            in_process: in_process(bootstrap)?,
            api_docs: api_docs(bootstrap),
            usage,
            span_entries: Arc::new(SpanEntries::from_bootstrap(bootstrap)),
            store_wait: Arc::new(store_wait(bootstrap, start_bound, Arc::clone(&clock))),
            snapshot_wait: Arc::new(StoreWait::new(start_bound, clock)),
            collector: CollectLimits {
                body_bytes: server.collector.max_body_size(),
                events: server.collector.max_events(),
            },
            connections: ListenerConnections {
                api: connections_of(bootstrap, Role::Api),
                ops: connections_of(bootstrap, Role::Ops),
            },
            ..defaults
        })
    }
}

impl SpanEntries {
    /// `observability.tracing.spanAttributes`, empty when unset.
    ///
    /// ```
    /// use semaffore_config::Bootstrap;
    /// use semaffore_http::SpanEntries;
    ///
    /// let bootstrap = Bootstrap::from_yaml_with("version: 2\nconnections: {fs: {type: file, path: .}}\nflags: {sources: [{connection: fs, key: a.json}]}\n", &Default::default())?;
    /// assert_eq!(SpanEntries::from_bootstrap(&bootstrap), SpanEntries::default());
    /// # Ok::<(), semaffore_config::ConfigError>(())
    /// ```
    #[must_use]
    pub fn from_bootstrap(bootstrap: &Bootstrap) -> Self {
        let lists = bootstrap
            .observability
            .tracing
            .as_ref()
            .and_then(|tracing| tracing.span_attributes.as_ref());
        let Some(lists) = lists else {
            return Self::default();
        };
        Self {
            request_headers: lists.request_headers.clone(),
            flag_metadata: lists.flag_metadata.clone(),
            refused_headers: lists.refused_headers.clone(),
        }
    }
}

/// The connections of the listener of `role`, none open yet, with its `maxConnections`.
fn connections_of(bootstrap: &Bootstrap, role: Role) -> Arc<Connections> {
    let cap = bootstrap
        .server
        .listener(role)
        .and_then(|(_, listener)| listener.connection_cap());
    Arc::new(Connections::new(cap))
}

/// `segments.waitForStores` (default true), bounded by the start bound.
fn store_wait(bootstrap: &Bootstrap, start_bound: Duration, clock: Arc<dyn Elapsed>) -> StoreWait {
    let off = bootstrap
        .segments
        .as_ref()
        .is_some_and(|segments| segments.wait_for_stores == Some(false));
    if off {
        return StoreWait::off();
    }
    StoreWait::new(start_bound, clock)
}

/// The port of the api listener as the page of the API document names it; empty when there is not one api listener.
fn api_port(bootstrap: &Bootstrap) -> String {
    let mut api = bootstrap
        .server
        .listeners
        .iter()
        .filter(|l| l.role.unwrap_or(Role::Api) == Role::Api);
    let first = api.next();
    if api.next().is_some() {
        return String::new();
    }
    first
        .and_then(|l| l.address.as_deref())
        .unwrap_or(semaffore_config::DEFAULT_API_ADDRESS)
        .rsplit_once(':')
        .map_or_default(|(_, port)| format!("port {port}"))
}

/// `server.ops.swagger`, when it is enabled.
fn api_docs(bootstrap: &Bootstrap) -> Option<ApiDocs> {
    let swagger = bootstrap.server.ops.as_ref()?.swagger.as_ref()?;
    swagger.enabled.then(|| ApiDocs {
        // an empty one is unset, as the check of the file and semaphore read it; a checked file has no other that is
        // refused here
        public_url: swagger
            .public_url
            .as_deref()
            .and_then(|url| PublicUrl::new(url).ok()),
        listener: api_port(bootstrap),
    })
}

/// What the flag configuration shows, when `server.inProcessEvaluation` turns its route on.
fn in_process(bootstrap: &Bootstrap) -> Result<Option<Arc<InProcess>>, SettingsError> {
    let setting = &bootstrap.server.in_process_evaluation;
    if !setting.enabled() {
        return Ok(None);
    }
    let shown = configured_enrichment(&bootstrap.evaluation)?;
    let bound = |value: u64| usize::try_from(value).unwrap_or(usize::MAX);
    Ok(Some(Arc::new(InProcess {
        enrichment: ShownEnrichment::new(&shown).map_err(|_| SettingsError::Enrichment)?,
        limits: InlineLimits {
            segment_ids: bound(setting.max_inlined_segment_ids()),
            segment_bytes: bound(setting.max_inlined_segment_bytes()),
            flag_bytes: bound(setting.max_inlined_flag_bytes()),
            flag_set_bytes: bound(setting.max_inlined_flag_set_bytes()),
        },
    })))
}

/// `evaluation.contextEnrichment` as JSON attributes.
fn configured_enrichment(
    evaluation: &semaffore_config::Evaluation,
) -> Result<Attributes, SettingsError> {
    evaluation
        .context_enrichment
        .iter()
        .map(|(key, value)| {
            let json = serde_json::to_value(value).map_err(|_| SettingsError::Enrichment)?;
            Ok((key.clone(), json))
        })
        .collect()
}

/// [`configured_enrichment`], with the environment under `env` when it is not empty (Go
/// `flagruntime.newEnrichment`).
fn enrichment_of(evaluation: &semaffore_config::Evaluation) -> Result<Attributes, SettingsError> {
    let mut values = configured_enrichment(evaluation)?;
    if let Some(environment) = evaluation.environment.as_deref().filter(|e| !e.is_empty()) {
        values.insert(
            "env".to_owned(),
            serde_json::Value::String(environment.to_owned()),
        );
    }
    Ok(values)
}
