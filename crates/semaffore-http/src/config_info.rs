//! The `config` object of `GET /info`: semaphore `model.ConfigInfo`, its field names, order and omission rules.
//!
//! What semaphore has and this relay does not (rounds it rejects, restarts that are pending, problems of a flag set
//! other than an admin key collision) is said as semaphore says it with that feature off.

use std::collections::BTreeMap;

use jiff::Timestamp;
use semaffore_core::report::{LoadReport, SegmentCounts, SetReport};
use semaffore_core::state::{Collisions, Status};
use serde::Serialize;

/// The object, ready to serialize.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigInfo {
    flag_sources: FlagSources,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    request_limits: Vec<RequestLimitInfo>,
    reloads: Reloads,
    staleness: Staleness,
    last_reload: Round,
    last_applied: Round,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_rejected: Option<Round>,
    flag_sets: Vec<FlagSetInfo>,
    objects: Vec<ObjectState>,
    withdrawn: Vec<Withdrawn>,
    pending_restart: Vec<&'static str>,
    public: Public,
    state: CacheInfo,
    disabled_admin_keys: usize,
    generation: u64,
    snapshot: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FlagSources {
    #[serde(skip_serializing_if = "Option::is_none")]
    last_pass: Option<Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error_at: Option<Timestamp>,
    content_checksum: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
    objects: Vec<Object>,
    invalid: Vec<Invalid>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    incomplete_sources: Vec<Incomplete>,
    generation: u64,
    passes: u64,
    failures: u64,
    passes_seen: u64,
    flag_sets: usize,
    flags: usize,
}

#[derive(Serialize)]
struct Object {
    name: String,
    kind: &'static str,
    connection: String,
    key: String,
    checksum: String,
    size: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Invalid {
    file: String,
    reason: String,
    kept_previous: bool,
}

#[derive(Serialize)]
struct Incomplete {
    source: String,
    reason: &'static str,
    detail: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RequestLimitInfo {
    connection: String,
    max_per_second: u32,
    refused: u64,
}

#[derive(Serialize)]
struct Reloads {
    applied: u64,
    ignored: u64,
    rejected: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Staleness {
    #[serde(skip_serializing_if = "Option::is_none")]
    last_confirmed: Option<Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_successful_reload: Option<Timestamp>,
    age_seconds: f64,
}

#[derive(Clone, Serialize)]
struct Round {
    #[serde(skip_serializing_if = "Option::is_none")]
    at: Option<Timestamp>,
    outcome: &'static str,
    code: &'static str,
    generation: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FlagSetInfo {
    name: String,
    state: &'static str,
    problems: Vec<Problem>,
    flags: usize,
    api_keys: usize,
    rejected: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    segments: Option<SegmentCountsInfo>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SegmentCountsInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    dynamic_states: Option<DynamicStates>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    unresolved_names: Vec<String>,
    r#static: usize,
    dynamic: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    unresolved: Option<usize>,
}

#[derive(Serialize)]
struct DynamicStates {
    valid: usize,
    rejected: usize,
}

/// semaphore `maxUnresolvedNames`.
const MAX_UNRESOLVED_NAMES: usize = 5;

fn segment_counts(counts: &SegmentCounts) -> SegmentCountsInfo {
    SegmentCountsInfo {
        dynamic_states: (counts.dynamic > 0).then(|| DynamicStates {
            valid: counts.dynamic.saturating_sub(counts.rejected),
            rejected: counts.rejected,
        }),
        unresolved_names: counts
            .unresolved
            .iter()
            .take(MAX_UNRESOLVED_NAMES)
            .cloned()
            .collect(),
        r#static: counts.fixed,
        dynamic: counts.dynamic,
        unresolved: Some(counts.unresolved.len()).filter(|count| *count > 0),
    }
}

#[derive(Serialize)]
struct Problem {
    code: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ObjectState {
    name: String,
    kind: &'static str,
    state: &'static str,
    checksum_held: String,
    checksum_listed: String,
    flags: usize,
    rejected: u32,
    kept: u32,
}

#[derive(Serialize)]
struct Withdrawn {
    name: String,
    generation: u64,
}

#[derive(Serialize)]
struct Public {
    sets: Vec<String>,
    flags: usize,
    present: bool,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CacheInfo {
    last_save_error: &'static str,
    saves: u64,
    save_errors: u64,
    kept_flags: u32,
    enabled: bool,
}

const fn round(report: &LoadReport) -> Round {
    let applied = report.tally.generation > 0;
    Round {
        at: report.tally.last_applied,
        outcome: if applied { "applied" } else { "" },
        code: if applied { "applied" } else { "" },
        generation: report.tally.generation,
    }
}

fn flag_sources(report: &LoadReport) -> FlagSources {
    let tally = &report.tally;
    let first = report.place.incomplete.first();
    FlagSources {
        last_pass: tally.last_pass,
        last_error_at: first.and(tally.last_failure),
        content_checksum: report.content_checksum.clone(),
        last_error: first.map(|place| {
            format!(
                "polling: pass failed: cannot list {}: {}",
                place.source, place.code
            )
        }),
        objects: report
            .place
            .objects
            .iter()
            .map(|object| Object {
                name: object.name.clone(),
                kind: object.kind.word(),
                connection: object.connection.clone(),
                key: object.key.clone(),
                checksum: object.checksum.clone(),
                size: object.size,
            })
            .collect(),
        invalid: report
            .place
            .invalid
            .iter()
            .map(|file| Invalid {
                file: file.file.clone(),
                reason: file.reason.clone(),
                kept_previous: file.kept_previous,
            })
            .collect(),
        incomplete_sources: report
            .place
            .incomplete
            .iter()
            .map(|place| Incomplete {
                source: place.source.clone(),
                reason: place.code,
                detail: "the last pass of the place failed",
            })
            .collect(),
        generation: tally.generation,
        passes: tally.passes,
        failures: tally.failures,
        passes_seen: tally.passes,
        flag_sets: report.sets.len(),
        // semaphore counts the flags of the flag files: one that two flag sets name counts once
        flags: report
            .place
            .objects
            .iter()
            .filter(|object| object.kind.word() == "flags")
            .map(|object| object.flags.saturating_add(object.rejected))
            .sum(),
    }
}

/// semaphore `deriveRouting`: a flag set that lost a key to the admin keys is degraded and counts the keys it keeps.
fn flag_set(set: &SetReport, collisions: &Collisions) -> FlagSetInfo {
    let lost = collisions.lost_keys.get(&set.name).copied();
    FlagSetInfo {
        name: set.name.clone(),
        state: if lost.is_some() || set.rejected > 0 {
            "degraded"
        } else {
            "ready"
        },
        problems: lost
            .map(|_| Problem {
                code: "admin-key-collision",
            })
            .into_iter()
            .collect(),
        flags: set.flags,
        api_keys: set.api_keys.saturating_sub(lost.unwrap_or_default()),
        rejected: u32::try_from(set.rejected).unwrap_or(u32::MAX),
        segments: set.segments.as_ref().map(segment_counts),
    }
}

/// The latest round: a rejected one, an ignored one, or the last that applied.
fn last_round(report: &LoadReport, ignored: Option<Timestamp>, rejected: Option<&Round>) -> Round {
    match (rejected, ignored) {
        (Some(rejection), ignored) if rejection.at > ignored => rejection.clone(),
        (_, Some(at)) if report.tally.last_applied.is_none_or(|applied| at > applied) => Round {
            at: Some(at),
            outcome: "ignored",
            code: "unchanged",
            generation: report.tally.generation,
        },
        (_, Some(_) | None) => round(report),
    }
}

/// The object as of `now`.
pub fn config_info(status: &Status, now: Timestamp) -> ConfigInfo {
    let report = status.report();
    let tally = &report.tally;
    let cache = status.cache_state();
    let collisions = status.collisions();
    let ignored = status.ignored_reloads();
    let rejected = status.rejected_reloads();
    // semaphore drops the last rejection when a later round applies
    let last_rejected = rejected
        .last
        .filter(|at| tally.last_applied.is_none_or(|applied| *at > applied))
        .map(|at| Round {
            at: Some(at),
            outcome: "rejected",
            code: "invalid-bootstrap",
            generation: tally.generation,
        });
    let age = tally
        .last_pass
        .map_or(0.0, |at| now.duration_since(at).as_secs_f64().max(0.0));
    let mut withdrawn: BTreeMap<u64, Vec<&str>> = BTreeMap::new();
    for (name, generation) in &tally.withdrawn {
        withdrawn.entry(*generation).or_default().push(name);
    }
    ConfigInfo {
        flag_sources: flag_sources(&report),
        request_limits: status
            .request_limits()
            .iter()
            .map(|limit| RequestLimitInfo {
                connection: limit.connection.clone(),
                max_per_second: limit.max_per_second,
                refused: limit.limit.refused(),
            })
            .collect(),
        reloads: Reloads {
            applied: tally.generation,
            // semaphore counts the round of the bootstrap file, which changes nothing
            ignored: ignored.count.saturating_add(1),
            rejected: rejected.count,
        },
        staleness: Staleness {
            last_confirmed: tally.last_pass,
            last_successful_reload: tally.last_applied,
            age_seconds: age,
        },
        last_reload: last_round(&report, ignored.last, last_rejected.as_ref()),
        last_applied: round(&report),
        last_rejected,
        flag_sets: report
            .sets
            .iter()
            .map(|set| flag_set(set, &collisions))
            .collect(),
        objects: report
            .place
            .objects
            .iter()
            .map(|object| ObjectState {
                name: object.name.clone(),
                kind: object.kind.word(),
                state: "ok",
                checksum_held: object.checksum.clone(),
                checksum_listed: object.checksum.clone(),
                flags: object.flags,
                rejected: u32::try_from(object.rejected).unwrap_or(u32::MAX),
                kept: 0,
            })
            .collect(),
        withdrawn: withdrawn
            .into_iter()
            .flat_map(|(generation, names)| {
                names.into_iter().map(move |name| Withdrawn {
                    name: name.to_owned(),
                    generation,
                })
            })
            .collect(),
        pending_restart: status.pending_restart().to_vec(),
        public: Public {
            present: !report.public_sets.is_empty(),
            sets: report.public_sets.clone(),
            flags: report.public_flags,
        },
        state: CacheInfo {
            last_save_error: if cache.last_failed { "save failed" } else { "" },
            saves: cache.saves,
            save_errors: cache.save_errors,
            kept_flags: 0,
            enabled: cache.enabled,
        },
        disabled_admin_keys: collisions.disabled_admin_keys,
        generation: tally.generation,
        snapshot: tally.generation,
    }
}
