//! The settings of the HTTP surface from the bootstrap file.

use super::{DEFAULT_START_TIMEOUT, WireError, api_address, connections_of};
use semaffore_config::Bootstrap;
use semaffore_config::PublicUrl;
use semaffore_config::Role;
use semaffore_core::InProcess;
use semaffore_core::InlineLimits;
use semaffore_core::Monotonic;
use semaffore_core::ShownEnrichment;
use semaffore_http::ApiDocs;
use semaffore_http::ListenerConnections;
use semaffore_http::Settings;
use semaffore_http::SpanEntries;
use semaffore_http::StoreWait;
use semaffore_usage::UsageLedger;
use std::sync::Arc;

/// The settings of the HTTP surface from the bootstrap file.
pub(crate) fn settings_of(
    bootstrap: &Bootstrap,
    usage: Option<Arc<UsageLedger>>,
) -> Result<Settings, WireError> {
    let server = &bootstrap.server;
    let defaults = Settings::default();
    Ok(Settings {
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
        span_entries: Arc::new(span_entries(bootstrap)),
        store_wait: Arc::new(store_wait(bootstrap)),
        snapshot_wait: Arc::new(start_wait(bootstrap)),
        collector: semaffore_http::CollectLimits {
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

/// `segments.waitForStores` (default true), bounded by the start bound.
pub(super) fn store_wait(bootstrap: &Bootstrap) -> StoreWait {
    let off = bootstrap
        .segments
        .as_ref()
        .is_some_and(|segments| segments.wait_for_stores == Some(false));
    if off {
        return StoreWait::off();
    }
    start_wait(bootstrap)
}

/// A wait of the readiness that ends at the start bound.
pub(super) fn start_wait(bootstrap: &Bootstrap) -> StoreWait {
    StoreWait::new(
        bootstrap
            .start_timeout
            .map_or(DEFAULT_START_TIMEOUT, semaffore_config::Duration::get),
        Arc::new(Monotonic::start()),
    )
}

/// `observability.tracing.spanAttributes`, empty when unset.
pub(crate) fn span_entries(bootstrap: &Bootstrap) -> SpanEntries {
    let lists = bootstrap
        .observability
        .tracing
        .as_ref()
        .and_then(|tracing| tracing.span_attributes.as_ref());
    let Some(lists) = lists else {
        return SpanEntries::default();
    };
    SpanEntries {
        request_headers: lists.request_headers.clone(),
        flag_metadata: lists.flag_metadata.clone(),
        refused_headers: lists.refused_headers.clone(),
    }
}

/// `server.ops.swagger`, when it is enabled.
pub(super) fn api_docs(bootstrap: &Bootstrap) -> Option<ApiDocs> {
    let swagger = bootstrap.server.ops.as_ref()?.swagger.as_ref()?;
    let listener = api_address(bootstrap)
        .ok()
        .and_then(|address| {
            address
                .rsplit_once(':')
                .map(|(_, port)| format!("port {port}"))
        })
        .unwrap_or_default();
    swagger.enabled.then(|| ApiDocs {
        // an empty one is unset, as the check of the file and semaphore read it; a checked file has no other that is
        // refused here
        public_url: swagger
            .public_url
            .as_deref()
            .and_then(|url| PublicUrl::new(url).ok()),
        listener,
    })
}

/// What the flag configuration shows, when `server.inProcessEvaluation` turns its route on.
pub(super) fn in_process(bootstrap: &Bootstrap) -> Result<Option<Arc<InProcess>>, WireError> {
    let setting = &bootstrap.server.in_process_evaluation;
    if !setting.enabled() {
        return Ok(None);
    }
    let shown = configured_enrichment(&bootstrap.evaluation)?;
    let bound = |value: u64| usize::try_from(value).unwrap_or(usize::MAX);
    Ok(Some(Arc::new(InProcess {
        enrichment: ShownEnrichment::new(&shown).map_err(|_| WireError::Enrichment)?,
        limits: InlineLimits {
            segment_ids: bound(setting.max_inlined_segment_ids()),
            segment_bytes: bound(setting.max_inlined_segment_bytes()),
            flag_bytes: bound(setting.max_inlined_flag_bytes()),
            flag_set_bytes: bound(setting.max_inlined_flag_set_bytes()),
        },
    })))
}

/// `evaluation.contextEnrichment` as JSON attributes.
pub(super) fn configured_enrichment(
    evaluation: &semaffore_config::Evaluation,
) -> Result<serde_json::Map<String, serde_json::Value>, WireError> {
    evaluation
        .context_enrichment
        .iter()
        .map(|(key, value)| {
            let json = serde_json::to_value(value).map_err(|_| WireError::Enrichment)?;
            Ok((key.clone(), json))
        })
        .collect()
}

/// [`configured_enrichment`], with the environment under `env` when it is not empty (Go
/// `flagruntime.newEnrichment`).
pub(super) fn enrichment_of(
    evaluation: &semaffore_config::Evaluation,
) -> Result<serde_json::Map<String, serde_json::Value>, WireError> {
    let mut values = configured_enrichment(evaluation)?;
    if let Some(environment) = evaluation.environment.as_deref().filter(|e| !e.is_empty()) {
        values.insert(
            "env".to_owned(),
            serde_json::Value::String(environment.to_owned()),
        );
    }
    Ok(values)
}
