//! The `config` object of `GET /info`: semaphore `model.ConfigInfo`, its field names, order and omission rules.
//!
//! What semaphore has and this relay does not (rounds it rejects, restarts that are pending, problems of a flag set
//! other than an admin key collision) is said as semaphore says it with that feature off.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;

use jiff::Timestamp;
use semaffore_core::{
    Bindings, Collisions, DialState, IgnoredReloads, IncompleteSource, LoadReport, MAX_PROBLEMS,
    MetaStatus, START_CUT, SegmentCounts, SegmentStates, SegmentsHandle, SetReport, Snapshot,
    SnapshotState, Status, VersionSource,
};
use serde::Serialize;
use utoipa::ToSchema;

/// The object, ready to serialize.
#[derive(Serialize, ToSchema)]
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
    #[serde(skip_serializing_if = "Vec::is_empty")]
    segment_stores: Vec<SegmentStore>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    exporters: Vec<Exporter>,
    #[serde(skip_serializing_if = "Option::is_none")]
    segment_bindings: Option<SegmentBindings>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    unknown_fields: Vec<UnknownFields>,
    withdrawn: Vec<Withdrawn>,
    pending_restart: Vec<&'static str>,
    public: Public,
    state: CacheInfo,
    disabled_admin_keys: usize,
    /// Log lines that a full queue dropped; an addition of this relay.
    #[serde(skip_serializing_if = "Option::is_none")]
    dropped_log_lines: Option<u64>,
    generation: u64,
    snapshot: u64,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct FlagSources {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    last_pass: Option<Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    last_error_at: Option<Timestamp>,
    content_checksum: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
    objects: Vec<HeldObject>,
    invalid: Vec<Invalid>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    incomplete_sources: Vec<Incomplete>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    waiting_for: Vec<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    start_timed_out: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    restored_unconfirmed: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    start_claim_moves: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    slow_reads: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    slow_objects: Option<usize>,
    generation: u64,
    passes: u64,
    failures: u64,
    passes_seen: u64,
    flag_sets: usize,
    flags: usize,
    invalid_count: usize,
    /// This relay's own: the passes of each configured place.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    sources: Vec<SourceInfo>,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct SourceInfo {
    source: String,
    passes: u64,
    failures: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    last_pass: Option<Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    last_error_at: Option<Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
}

#[derive(Serialize, ToSchema)]
struct HeldObject {
    name: String,
    kind: &'static str,
    connection: String,
    key: String,
    checksum: String,
    size: u64,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct Invalid {
    file: String,
    reason: String,
    kept_previous: bool,
}

#[derive(Serialize, ToSchema)]
struct Incomplete {
    source: String,
    reason: &'static str,
    detail: &'static str,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct RequestLimitInfo {
    connection: String,
    max_per_second: u32,
    refused: u64,
}

#[derive(Serialize, ToSchema)]
struct Reloads {
    applied: u64,
    ignored: u64,
    rejected: u64,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct Staleness {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    last_confirmed: Option<Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    last_successful_reload: Option<Timestamp>,
    age_seconds: f64,
}

#[derive(Clone, Serialize, ToSchema)]
struct Round {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    at: Option<Timestamp>,
    outcome: &'static str,
    code: &'static str,
    generation: u64,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct FlagSetInfo {
    name: String,
    /// This relay's own: connection and key of the flag set file, none for the set of the `flags` block.
    #[serde(skip_serializing_if = "Option::is_none")]
    file: Option<String>,
    state: &'static str,
    problems: Vec<Problem>,
    flags: usize,
    api_keys: usize,
    rejected: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    segments: Option<SegmentCountsInfo>,
}

#[derive(Serialize, ToSchema)]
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
    /// Definitions that are not loaded, the first of them.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    conflicts: Vec<Conflict>,
    #[serde(rename = "conflictCount", skip_serializing_if = "Option::is_none")]
    conflict_count: Option<usize>,
}

#[derive(Serialize, ToSchema)]
struct Conflict {
    name: String,
    kept: String,
    skipped: String,
}

#[derive(Serialize, ToSchema)]
struct DynamicStates {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    snapshots: Vec<SnapshotVersionInfo>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    lookups: Vec<SnapshotVersionInfo>,
    valid: usize,
    rejected: usize,
    #[serde(rename = "storeError")]
    store_error: usize,
    healthy: usize,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct SnapshotVersionInfo {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    version_source: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sdk: Option<SdkInfo>,
    /// Why the metadata of the segment cannot be used; an addition of this relay.
    #[serde(skip_serializing_if = "Option::is_none")]
    metadata_error: Option<String>,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct SdkInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    updated_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    members: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    format: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    mismatches: Vec<Mismatch>,
    version: i64,
    pending: bool,
    stale: bool,
    // semaphore says `false` too: its JSON writer leaves no false value out
    format_unsupported: bool,
}

#[derive(Serialize, ToSchema)]
struct Mismatch {
    field: &'static str,
    writer: String,
    relay: String,
}

#[derive(Serialize, ToSchema)]
struct SegmentStore {
    name: String,
    kind: &'static str,
    state: &'static str,
    /// Lookups refused at once while the connection was being dialled; left out while there are none, so `/info` reads as
    /// semaphore's until then.
    #[serde(
        rename = "refusedWhileDialing",
        skip_serializing_if = "Option::is_none"
    )]
    refused_while_dialing: Option<u64>,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct Exporter {
    name: String,
    kind: &'static str,
    state: &'static str,
    last_error: &'static str,
    /// An addition of this relay, left out while `lastError` is `none`.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    last_error_at: Option<Timestamp>,
    /// Failed flushes; an addition of this relay, left out while there are none.
    #[serde(skip_serializing_if = "Option::is_none")]
    flush_failures: Option<u64>,
    queued: u64,
    /// Uses the store took; an addition of this relay, left out while there are none.
    #[serde(skip_serializing_if = "Option::is_none")]
    usage_written: Option<i64>,
    usage_lost: i64,
    /// Uses given up for any reason; an addition of this relay.
    usage_dropped: i64,
    read_only: bool,
}

#[derive(Serialize, ToSchema)]
struct SegmentBindings {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    snapshots: Vec<ConnectionSnapshots>,
    live: usize,
    /// Members held in memory, a set that flag sets share counted once.
    #[serde(rename = "heldMembers", skip_serializing_if = "Option::is_none")]
    #[schema(value_type = usize)]
    held_members: Option<NonZeroUsize>,
    /// The answer cache of each lookup segment, one that flag sets share told once.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    lookups: Vec<LookupCache>,
}

#[derive(Serialize, ToSchema)]
struct LookupCache {
    connection: String,
    name: String,
    entries: usize,
    breaker: BreakerInForce,
}

/// The settings of the breaker of a lookup segment, the override of its definition applied.
#[derive(Serialize, ToSchema)]
struct BreakerInForce {
    enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    failures: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    cooldown: Option<semaffore_config::Duration>,
}

#[derive(Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
struct ConnectionSnapshots {
    connection: String,
    loaded: usize,
    stale: usize,
    missing: usize,
    never_loaded: usize,
    members: usize,
}

#[derive(Serialize, ToSchema)]
struct UnknownFields {
    kind: &'static str,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    fields: Vec<String>,
    count: usize,
}

fn snapshot_version(state: SnapshotState) -> SnapshotVersionInfo {
    let mismatches: Vec<Mismatch> = state
        .mismatches
        .into_iter()
        .map(|m| Mismatch {
            field: m.field,
            writer: m.writer,
            relay: m.relay,
        })
        .collect();
    let version_source = match state.source {
        VersionSource::Unversioned => None,
        VersionSource::Key => Some("key"),
        VersionSource::Sdk => Some("sdk"),
    };
    let shown = |MetaStatus { meta, stale }| SdkInfo {
        // a writer that names no format wrote the first one (semaphore `FormatLabel`)
        format: meta.writer.format.or_else(|| Some("1".to_owned())),
        mismatches,
        format_unsupported: false,
        updated_at: meta.updated_at,
        members: meta.members,
        version: meta.version.unwrap_or_default(),
        pending: meta.pending,
        stale,
    };
    // a format that is not read: nothing else of the metadata is shown
    let sdk = match state.unsupported {
        Some((format, failed, pending)) => Some(SdkInfo {
            format: Some(format),
            mismatches: Vec::new(),
            format_unsupported: true,
            updated_at: None,
            members: None,
            version: 0,
            pending,
            stale: failed,
        }),
        None => state.meta.map(shown),
    };
    SnapshotVersionInfo {
        name: state.name,
        version_source,
        sdk,
        metadata_error: state.fault.map(|fault| fault.to_string()),
    }
}

/// semaphore `addSegmentInfo`: the live state of the dynamic segments of the served flag sets.
struct SegmentInfo {
    sets: BTreeMap<String, SegmentStates>,
    stores: Vec<SegmentStore>,
    bindings: Option<SegmentBindings>,
}

fn segment_info(status: &Status, served: &Snapshot) -> SegmentInfo {
    let mut sets = BTreeMap::new();
    let mut used = BTreeSet::new();
    let mut bindings = Bindings::default();
    for set in served.sets() {
        let Some(SegmentsHandle(segments)) = &set.segments else {
            continue;
        };
        used.extend(segments.connections());
        bindings.add(segments);
        sets.insert(set.name.clone(), segments.info());
    }
    let stores = status
        .segment_stores()
        .into_iter()
        .flat_map(|stores| &stores.0)
        .map(|(name, store)| SegmentStore {
            name: name.clone(),
            kind: store.kind(),
            state: if used.contains(name.as_str()) {
                match store.dial_state() {
                    DialState::Connecting => "connecting",
                    DialState::Connected => "connected",
                    DialState::Failed => "error",
                }
            } else {
                "idle"
            },
            refused_while_dialing: Some(store.refused_while_dialing()).filter(|count| *count > 0),
        })
        .collect();
    let bindings = (bindings.live() > 0).then(|| SegmentBindings {
        live: bindings.live(),
        held_members: NonZeroUsize::new(bindings.held_members()),
        lookups: lookup_caches(&bindings),
        snapshots: bindings
            .snapshots()
            .iter()
            .map(|(connection, held)| ConnectionSnapshots {
                connection: connection.clone(),
                loaded: held.loaded,
                stale: held.stale,
                missing: held.missing,
                never_loaded: held.never_loaded,
                members: held.members,
            })
            .collect(),
    });
    SegmentInfo {
        sets,
        stores,
        bindings,
    }
}

/// The caches of the lookup segments, by connection and name.
fn lookup_caches(bindings: &Bindings) -> Vec<LookupCache> {
    let mut found = bindings.lookups().to_vec();
    found.sort();
    found
        .into_iter()
        .map(|seg| LookupCache {
            connection: seg.connection,
            name: seg.name,
            entries: seg.entries,
            breaker: BreakerInForce {
                enabled: seg.breaker.is_some(),
                failures: seg.breaker.map(|b| b.failures()),
                cooldown: seg
                    .breaker
                    .and_then(|b| semaffore_config::Duration::of(b.cooldown())),
            },
        })
        .collect()
}

const MAX_CONFLICTS: usize = 20;

/// semaphore `maxUnresolvedNames`.
const MAX_UNRESOLVED_NAMES: usize = 5;

fn segment_counts(counts: &SegmentCounts, states: Option<SegmentStates>) -> SegmentCountsInfo {
    let states = states.unwrap_or_default();
    SegmentCountsInfo {
        conflict_count: Some(states.conflicts.len()).filter(|count| *count > 0),
        conflicts: states
            .conflicts
            .into_iter()
            .take(MAX_CONFLICTS)
            .map(|c| Conflict {
                name: c.name,
                kept: c.kept,
                skipped: c.skipped,
            })
            .collect(),
        dynamic_states: (counts.dynamic > 0).then(|| DynamicStates {
            snapshots: states.snapshots.into_iter().map(snapshot_version).collect(),
            lookups: states.lookups.into_iter().map(snapshot_version).collect(),
            valid: counts.dynamic.saturating_sub(counts.rejected),
            rejected: counts.rejected,
            store_error: states.store_error,
            healthy: states.healthy,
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

#[derive(Serialize, ToSchema)]
struct Problem {
    code: &'static str,
}

#[derive(Serialize, ToSchema)]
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

#[derive(Serialize, ToSchema)]
struct Withdrawn {
    name: String,
    generation: u64,
}

#[derive(Serialize, ToSchema)]
struct Public {
    sets: Vec<String>,
    flags: usize,
    present: bool,
}

#[derive(Serialize, ToSchema)]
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

/// semaphore cuts the read of the `flags` block at the start bound and lists the flag set as not usable until the
/// block answers.
fn cut_block(status: &Status) -> Option<Invalid> {
    let places = status.start_places()?;
    places.block_cut.as_ref().map(|read| Invalid {
        file: "the flags section of the bootstrap file".to_owned(),
        reason: format!("{read}: {START_CUT}"),
        kept_previous: false,
    })
}

/// The restored flag sets that no place has confirmed, those of a `flags` block that still waits included.
fn restored_unconfirmed(report: &LoadReport, status: &Status) -> usize {
    let block = status
        .start_places()
        .map_or(0, |places| places.block_restored);
    report.place.restored_unconfirmed.saturating_add(block)
}

/// The places that could not be listed: not the entries of flag sets, which semaphore lists as no source.
fn unlisted_places(report: &LoadReport) -> Vec<&IncompleteSource> {
    let mut entries: Vec<&IncompleteSource> = report.place.incomplete_entries.iter().collect();
    let mut places: Vec<&IncompleteSource> = report.place.incomplete.iter().collect();
    places.retain(|place| {
        let at = entries.iter().position(|entry| entry == place);
        at.map(|at| entries.swap_remove(at)).is_none()
    });
    places
}

fn flag_sources(report: &LoadReport, status: &Status) -> FlagSources {
    let tally = &report.tally;
    let places = unlisted_places(report);
    let first = places.first();
    let cut = cut_block(status).filter(|_| !report.place.cut_told);
    let cut_count = usize::from(cut.is_some());
    let mut invalid: Vec<Invalid> = report
        .place
        .invalid
        .iter()
        .map(|file| Invalid {
            file: file.file.clone(),
            reason: file.reason.clone(),
            kept_previous: file.kept_previous,
        })
        .collect();
    if let Some(cut) = cut {
        // semaphore sorts the files by name, the cut read among them, and lists the first ones
        let at = invalid.partition_point(|file| file.file <= cut.file);
        invalid.insert(at, cut);
        invalid.truncate(MAX_PROBLEMS);
    }
    // a merged report names the place that failed last; one of a single loader has the parts only
    let trouble = report
        .place
        .latest_trouble
        .clone()
        .or_else(|| first.map(|place| format!("cannot list {}: {}", place.source, place.code)))
        .or_else(|| {
            let unread = &report.place.unread_connections;
            (!unread.is_empty()).then(|| unread.join("; "))
        })
        .or_else(|| {
            let (connection, count) = report.place.start_cut.as_ref()?.first()?;
            Some(format!(
                "cannot read the connection {connection:?}: no read answered before its deadline ({count} objects took too long)"
            ))
        });
    let applied = tally.passes > 0 || tally.failures > 0;
    FlagSources {
        last_pass: tally.last_pass,
        last_error_at: trouble.as_ref().and(tally.last_failure),
        content_checksum: report.content_checksum.clone(),
        last_error: trouble.map(|trouble| format!("polling: pass failed: {trouble}")),
        objects: report
            .place
            .objects
            .iter()
            .map(|object| HeldObject {
                name: object.name.clone(),
                kind: object.kind.word(),
                connection: object.connection.clone(),
                key: object.key.clone(),
                checksum: object.checksum.clone(),
                size: object.size,
            })
            .collect(),
        invalid,
        incomplete_sources: places
            .iter()
            .map(|place| Incomplete {
                source: place.source.clone(),
                reason: place.code,
                detail: "the last pass of the place failed",
            })
            .collect(),
        waiting_for: report.place.waiting_for.clone(),
        start_timed_out: status.start_timed_out(),
        restored_unconfirmed: Some(restored_unconfirmed(report, status)).filter(|count| *count > 0),
        start_claim_moves: Some(report.place.start_claim_moves).filter(|count| *count > 0),
        slow_reads: Some(status.slow_reads()).filter(|count| *count > 0),
        slow_objects: Some(status.slow_objects()).filter(|count| *count > 0),
        generation: tally.generation,
        passes: tally.passes,
        failures: tally.failures,
        passes_seen: tally.passes,
        // semaphore counts what a pass applied: a copy restored from the cache directory counts from the first one
        flag_sets: if applied { report.sets.len() } else { 0 },
        // semaphore counts the flags of the flag files: one that two flag sets name counts once
        flags: report
            .place
            .objects
            .iter()
            .filter(|object| applied && object.kind.word() == "flags")
            .map(|object| object.flags.saturating_add(object.rejected))
            .sum(),
        invalid_count: report.place.invalid_count.saturating_add(cut_count),
        sources: report
            .sources
            .iter()
            .map(|source| SourceInfo {
                source: source.source.clone(),
                passes: source.passes,
                failures: source.failures,
                last_pass: source.last_pass,
                last_error_at: source.last_error_at,
                last_error: source.last_error.clone(),
            })
            .collect(),
    }
}

/// The flag sets served, each with its flag set file.
fn flag_sets(
    report: &LoadReport,
    collisions: &Collisions,
    states: &mut BTreeMap<String, SegmentStates>,
) -> Vec<FlagSetInfo> {
    report
        .sets
        .iter()
        .map(|set| FlagSetInfo {
            file: report.set_files.get(&set.name).cloned(),
            ..flag_set(set, collisions, states.remove(&set.name))
        })
        .collect()
}

/// semaphore `deriveRouting`: a flag set that lost a key to the admin keys is degraded and counts the keys it keeps.
fn flag_set(
    set: &SetReport,
    collisions: &Collisions,
    states: Option<SegmentStates>,
) -> FlagSetInfo {
    let lost = collisions.lost_keys.get(&set.name).copied();
    FlagSetInfo {
        file: None,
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
        segments: set
            .segments
            .as_ref()
            .map(|counts| segment_counts(counts, states)),
    }
}

/// The latest round: a rejected one, an ignored one, or the last that applied. `rejected` is the last rejection that no
/// applied round followed, with the number of ignored rounds that came before it.
// by order of events, not of stamps: the clock may move back
fn last_round(
    report: &LoadReport,
    ignored: IgnoredReloads,
    rejected: Option<&(Round, u64)>,
) -> Round {
    match (rejected, ignored.last) {
        (Some((rejection, before)), _) if *before == ignored.count => rejection.clone(),
        (_, Some(at)) if ignored.generation >= report.tally.generation => Round {
            at: Some(at),
            outcome: "ignored",
            code: "unchanged",
            generation: report.tally.generation,
        },
        (_, Some(_) | None) => round(report),
    }
}

fn exporters(status: &Status) -> Vec<Exporter> {
    status
        .exporters()
        .iter()
        .map(|flusher| {
            let state = flusher.state();
            Exporter {
                name: state.name,
                kind: state.kind,
                state: state.state,
                last_error: state.last_error,
                last_error_at: state.last_error_at,
                flush_failures: (state.flush_failures > 0).then_some(state.flush_failures),
                queued: state.queued,
                usage_written: Some(flusher.stats().written()).filter(|&n| n > 0),
                usage_lost: state.usage_lost,
                usage_dropped: state.usage_dropped,
                read_only: state.read_only,
            }
        })
        .collect()
}

fn unknown_fields(report: &LoadReport) -> Vec<UnknownFields> {
    report
        .unknown
        .iter()
        .map(|unknown| UnknownFields {
            kind: unknown.kind,
            fields: unknown.fields.clone(),
            count: unknown.count,
        })
        .collect()
}

/// The object as of `now`.
pub fn config_info(status: &Status, served: &Snapshot, now: Timestamp) -> ConfigInfo {
    let mut segments = segment_info(status, served);
    let report = status.report();
    let tally = &report.tally;
    let cache = status.cache_state();
    let collisions = status.collisions();
    let ignored = status.ignored_reloads();
    let rejected = status.rejected_reloads();
    // semaphore drops the last rejection when a later round applies
    let last_rejected = rejected
        .last
        .filter(|_| rejected.generation >= tally.generation)
        .map(|at| {
            let round = Round {
                at: Some(at),
                outcome: "rejected",
                code: "invalid-bootstrap",
                generation: tally.generation,
            };
            (round, rejected.ignored_before)
        });
    let age = tally
        .last_pass
        .map_or(0.0, |at| now.duration_since(at).as_secs_f64().max(0.0));
    let mut withdrawn: BTreeMap<u64, Vec<&str>> = BTreeMap::new();
    for (name, generation) in &tally.withdrawn {
        withdrawn.entry(*generation).or_default().push(name);
    }
    ConfigInfo {
        flag_sources: flag_sources(&report, status),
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
        last_reload: last_round(&report, ignored, last_rejected.as_ref()),
        last_applied: round(&report),
        last_rejected: last_rejected.map(|(round, _)| round),
        flag_sets: flag_sets(&report, &collisions, &mut segments.sets),
        segment_stores: segments.stores,
        exporters: exporters(status),
        segment_bindings: segments.bindings,
        unknown_fields: unknown_fields(&report),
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
        dropped_log_lines: status.dropped_log_lines(),
        generation: tally.generation,
        snapshot: tally.generation,
    }
}
