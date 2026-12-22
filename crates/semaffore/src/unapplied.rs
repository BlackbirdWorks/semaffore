//! Keys that semaphore applies and this relay does not.
//!
//! A key whose setting would change what semaphore does is refused as not supported ([`check`]). The keys that another
//! part of this relay is still to take stay accepted, and the start log names each one by its path, never by its value.

use semaffore_config::{Bootstrap, ConfigError, Connection, Pipelining};

/// Refuses the first key that semaphore would act on and this relay cannot honour.
///
/// # Errors
/// [`ConfigError::NotSupported`] with the path of the key.
pub fn check(bootstrap: &Bootstrap) -> Result<(), ConfigError> {
    refused(bootstrap)
        .into_iter()
        .next()
        .map_or(Ok(()), |key| Err(ConfigError::NotSupported { key }))
}

/// The paths of the keys that are refused. Zero, `auto` and `false` ask for nothing, so they pass.
#[must_use]
pub fn refused(bootstrap: &Bootstrap) -> Vec<String> {
    let mut out = Vec::new();
    let mut note = |set: bool, path: String| {
        if set {
            out.push(path);
        }
    };
    let given = |value: Option<i64>| value.is_some_and(|n| n != 0);
    for (name, connection) in &bootstrap.connections {
        if let Connection::Valkey(valkey) = connection {
            note(
                valkey.pipelining == Some(Pipelining::Always),
                format!("connections.{name}.pipelining"),
            );
            note(
                given(valkey.blocking_pipeline),
                format!("connections.{name}.blockingPipeline"),
            );
        }
    }
    note(
        bootstrap
            .flag_sets
            .as_ref()
            .is_some_and(|s| given(s.max_objects)),
        "flagSets.maxObjects".to_owned(),
    );
    if let Some(segments) = &bootstrap.segments {
        note(
            segments.lru.is_some_and(|lru| given(lru.shards)),
            "segments.lru.shards".to_owned(),
        );
        if let Some(resolver) = &segments.resolver {
            let base = "segments.resolver";
            note(given(resolver.max_overdue), format!("{base}.maxOverdue"));
            note(
                resolver.call_timeout.is_some(),
                format!("{base}.callTimeout"),
            );
            note(
                resolver.shutdown_grace.is_some(),
                format!("{base}.shutdownGrace"),
            );
            if let Some(tuning) = &resolver.default {
                note(
                    given(tuning.breaker_failures),
                    format!("{base}.default.breakerFailures"),
                );
                note(
                    tuning.breaker_cooldown.is_some(),
                    format!("{base}.default.breakerCooldown"),
                );
            }
        }
    }
    // semaphore serves its metrics unless the block turns them off
    note(
        bootstrap
            .observability
            .metrics
            .as_ref()
            .is_some_and(|m| m.enabled != Some(false)),
        "observability.metrics".to_owned(),
    );
    out
}

/// Logs each unapplied key at `warn`.
pub fn warn(bootstrap: &Bootstrap) {
    for key in keys(bootstrap) {
        tracing::warn!(key = %key, "bootstrap key is read but not applied");
    }
}

/// The paths of the keys the file sets that are accepted and not applied, in file order of the sections.
#[must_use]
pub fn keys(bootstrap: &Bootstrap) -> Vec<String> {
    let mut out = Vec::new();
    let mut note = |set: bool, path: String| {
        if set {
            out.push(path);
        }
    };
    note(bootstrap.cache_dir.is_some(), "cacheDir".to_owned());
    for (name, connection) in &bootstrap.connections {
        if let Connection::Valkey(valkey) = connection {
            note(
                valkey.force_single_client,
                format!("connections.{name}.forceSingleClient"),
            );
        }
    }
    if let Some(segments) = &bootstrap.segments {
        note(
            segments.wait_for_stores,
            "segments.waitForStores".to_owned(),
        );
    }
    out
}
