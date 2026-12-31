//! The usage exporter of the bootstrap file: its connection and settings.

use super::{EXPORTER_TIMEOUT, WireError, instance_id, unix_seconds};
use semaffore_config::Bootstrap;
use semaffore_config::Connection;
use semaffore_config::ExporterKind;
use semaffore_config::ValkeyConnection;
use semaffore_core::Lookup;
use semaffore_core::PassTrace;
use semaffore_core::UsageSink;
use semaffore_usage::FlushSettings;
use semaffore_usage::RetrySettings;
use semaffore_valkey::DialTracer;
use semaffore_valkey::GlideOptions;
use semaffore_valkey::Layout;
use semaffore_valkey::Retention;
use semaffore_valkey::ValkeyStore;
use semaffore_valkey::ValkeyUsageSink;
use std::sync::Arc;
use std::time::Duration;

/// An exporter and the connection it writes to.
pub(super) struct ExporterTarget<'a> {
    pub(super) name: &'a str,
    pub(super) exporter: &'a semaffore_config::Exporter,
    pub(super) connection: &'a str,
    pub(super) valkey: &'a ValkeyConnection,
}

/// The exporters of the file, in name order, each with its connection.
pub(super) fn exporter_targets(
    bootstrap: &Bootstrap,
) -> impl Iterator<Item = Result<ExporterTarget<'_>, WireError>> {
    bootstrap
        .exporters
        .iter()
        .map(|(name, exporter)| exporter_target(bootstrap, name, exporter))
}

pub(super) fn exporter_target<'a>(
    bootstrap: &'a Bootstrap,
    name: &'a str,
    exporter: &'a semaffore_config::Exporter,
) -> Result<ExporterTarget<'a>, WireError> {
    let fail = |what: &'static str| WireError::Exporter(name.to_owned(), what);
    if exporter.event_type.as_deref() != Some("usage") {
        return Err(fail("eventType must be usage"));
    }
    let connection = exporter
        .connection
        .as_deref()
        .ok_or_else(|| fail("connection is required"))?;
    let ExporterKind::Valkey = exporter.kind;
    let valkey = match bootstrap.connections.get(connection) {
        Some(Connection::Valkey(valkey)) => valkey,
        Some(Connection::File(_) | Connection::S3(_) | Connection::Unsupported) | None => {
            return Err(fail("connection must name a valkey connection"));
        }
    };
    Ok(ExporterTarget {
        name,
        exporter,
        connection,
        valkey,
    })
}

/// What the buckets of a usage exporter keep and under which keys.
pub(super) fn usage_layout(
    name: &str,
    exporter: &semaffore_config::Exporter,
) -> Result<(Retention, Layout), WireError> {
    Ok((
        usage_retention(name, exporter)?,
        usage_prefix(name, exporter)?,
    ))
}

/// The buckets of a usage exporter: one of the two kinds at least.
pub(super) fn usage_retention(
    name: &str,
    exporter: &semaffore_config::Exporter,
) -> Result<Retention, WireError> {
    let defaults = Retention::default();
    let retention = Retention {
        hourly: bucket(
            exporter.hourly_buckets,
            exporter.hourly_retention,
            defaults.hourly,
        ),
        daily: bucket(
            exporter.daily_buckets,
            exporter.daily_retention,
            defaults.daily,
        ),
        last_used: exporter
            .last_used_retention
            .map_or(defaults.last_used, semaffore_config::DelayOrZero::get),
    };
    if retention.hourly.is_zero() && retention.daily.is_zero() {
        return Err(WireError::Exporter(
            name.to_owned(),
            "hourlyBuckets and dailyBuckets cannot both be false",
        ));
    }
    Ok(retention)
}

/// The keys of a usage exporter, under its `keyPrefix`.
pub(super) fn usage_prefix(
    name: &str,
    exporter: &semaffore_config::Exporter,
) -> Result<Layout, WireError> {
    Layout::new(exporter.key_prefix.as_deref().unwrap_or_default())
        .map_err(|_| WireError::Exporter(name.to_owned(), "keyPrefix must not hold a brace"))
}

/// The sink of a `valkey` exporter, on its own client.
pub(super) async fn build_valkey_usage_sink(
    (name, exporter): (&str, &semaffore_config::Exporter),
    (connection, valkey): (&str, &ValkeyConnection),
    (dial_tracer, pass_trace): (Option<DialTracer>, PassTrace),
    var: &Lookup,
) -> Result<Arc<dyn UsageSink>, WireError> {
    let (retention, layout) = usage_layout(name, exporter)?;
    // the exporter's own client: the local endpoint of the segments may be read-only while the writes go elsewhere
    let options = GlideOptions {
        default_io_timeout: Some(EXPORTER_TIMEOUT),
        dial_tracer,
        pass_trace,
        ..GlideOptions::default()
    };
    let store = ValkeyStore::connect_with(connection, valkey, &options, var).await?;
    Ok(Arc::new(ValkeyUsageSink::new(
        store,
        layout,
        retention,
        Box::new(unix_seconds),
        &instance_id(),
    )))
}

/// The flush settings of an exporter entry, defaults of semaphore `bootstrap/defaults.go` for what it leaves out.
pub(super) fn flush_settings(
    name: &str,
    exporter: &semaffore_config::Exporter,
) -> Result<FlushSettings, WireError> {
    let fail = |what: &'static str| WireError::Exporter(name.to_owned(), what);
    let mut settings = FlushSettings::default();
    if let Some(interval) = exporter.flush_interval {
        settings.interval = interval.get();
    }
    if let Some(max) = exporter.max_event_in_memory {
        settings.max_in_memory =
            usize::try_from(max).map_err(|_| fail("maxEventInMemory is out of range"))?;
    }
    if let Some(drain) = exporter.drain_timeout {
        settings.drain_timeout = drain.get();
    }
    if let Some(retry) = exporter.retry {
        let base = RetrySettings::default();
        settings.retry = RetrySettings {
            max_attempts: retry.max_attempts.map_or(Ok(base.max_attempts), |n| {
                u32::try_from(n).map_err(|_| fail("retry.maxAttempts is out of range"))
            })?,
            initial_backoff: retry
                .initial_backoff
                .map_or(base.initial_backoff, semaffore_config::Duration::get),
            max_backoff: retry
                .max_backoff
                .map_or(base.max_backoff, semaffore_config::Duration::get),
            max_elapsed: retry
                .max_elapsed
                .map_or(base.max_elapsed, semaffore_config::Duration::get),
            on_exhausted: match retry.on_exhausted {
                Some(semaffore_config::OnExhausted::Drop) => semaffore_usage::OnExhausted::Drop,
                Some(semaffore_config::OnExhausted::Keep) | None => {
                    semaffore_usage::OnExhausted::Keep
                }
            },
        };
    }
    Ok(settings)
}

/// The retention of a kind of bucket: zero when it is off (Go `retentionOf`).
pub(super) fn bucket(
    on: Option<bool>,
    set: Option<semaffore_config::Duration>,
    default: Duration,
) -> Duration {
    if on == Some(false) {
        return Duration::ZERO;
    }
    set.map_or(default, semaffore_config::Duration::get)
}
