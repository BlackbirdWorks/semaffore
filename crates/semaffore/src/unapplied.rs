//! Keys that semaphore applies and this relay reads without applying.
//!
//! They stay accepted so a file that works on semaphore starts; the start log names each one by its path, never by its
//! value.

use semaffore_config::{Bootstrap, Connection};

/// Logs each unapplied key at `warn`.
pub fn warn(bootstrap: &Bootstrap) {
    for key in keys(bootstrap) {
        tracing::warn!(key = %key, "bootstrap key is read but not applied");
    }
}

/// The paths of the keys the file sets that nothing applies, in file order of the sections.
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
        let base = format!("connections.{name}");
        match connection {
            Connection::File(_) => {}
            Connection::S3(s3) => {
                note(
                    s3.request_checksum_calculation.is_some(),
                    format!("{base}.requestChecksumCalculation"),
                );
                note(
                    s3.response_checksum_validation.is_some(),
                    format!("{base}.responseChecksumValidation"),
                );
            }
            Connection::Valkey(valkey) => {
                note(
                    valkey.max_requests_per_second.is_some(),
                    format!("{base}.maxRequestsPerSecond"),
                );
                note(valkey.pipelining.is_some(), format!("{base}.pipelining"));
                note(
                    valkey.blocking_pipeline.is_some(),
                    format!("{base}.blockingPipeline"),
                );
                note(
                    valkey.force_single_client,
                    format!("{base}.forceSingleClient"),
                );
                note(
                    valkey.retry.is_some_and(|r| r.backoff.is_some()),
                    format!("{base}.retry.backoff"),
                );
            }
        }
    }
    note(
        bootstrap
            .flag_sets
            .as_ref()
            .is_some_and(|s| s.max_objects.is_some()),
        "flagSets.maxObjects".to_owned(),
    );
    if let Some(segments) = &bootstrap.segments {
        note(
            segments.wait_for_stores,
            "segments.waitForStores".to_owned(),
        );
        note(
            segments.lru.is_some_and(|lru| lru.shards.is_some()),
            "segments.lru.shards".to_owned(),
        );
        if let Some(resolver) = &segments.resolver {
            note(
                resolver.max_overdue.is_some(),
                "segments.resolver.maxOverdue".to_owned(),
            );
            note(
                resolver.call_timeout.is_some(),
                "segments.resolver.callTimeout".to_owned(),
            );
            note(
                resolver.shutdown_grace.is_some(),
                "segments.resolver.shutdownGrace".to_owned(),
            );
            if let Some(tuning) = &resolver.default {
                note(
                    tuning.breaker_failures.is_some(),
                    "segments.resolver.default.breakerFailures".to_owned(),
                );
                note(
                    tuning.breaker_cooldown.is_some(),
                    "segments.resolver.default.breakerCooldown".to_owned(),
                );
                note(
                    tuning.no_breaker,
                    "segments.resolver.default.noBreaker".to_owned(),
                );
            }
        }
    }
    note(
        bootstrap.observability.metrics.is_some(),
        "observability.metrics".to_owned(),
    );
    out
}
