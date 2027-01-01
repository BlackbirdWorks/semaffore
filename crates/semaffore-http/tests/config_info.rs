//! `config.flagSources` of `/info` and the probes while flag sources are pending: semaphore's fields, filled by the
//! merge of the places.

#![cfg(test)]

pub mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use axum::body::Body;
use axum::extract::Request;
use common::sample_value;
use http_body_util::BodyExt as _;
use rstest::rstest;
use semaffore_config::ApiKey;
use semaffore_core::{
    CallBound, ConnStates, Due, IncompleteSource, LineDrops, LoadReport, MetaFault, MetaRead,
    Normalize, PlaceReport, Registry, SdkMeta, SegmentSetup, SegmentsHandle, SetSource, Source,
    SourceReport, Status, Store, WriterHints, meta_key, set_id,
};
use semaffore_eval::{Clock, Queries, RuleCost, RuleFailure, RuleKind};
use semaffore_http::{AppState, Settings, ops_router};
use semaffore_loader::{
    Coverage, Gather, Ghost, LaneEntry, LaneKey, LaneOut, Listing, Loader, LoaderConfig,
    RestoredLane,
};
use semaffore_testhelpers::{FixedClock, ManualTicker, MemoryStore, ScriptedSource, Steps};
use serde_json::{Value, json};
use tower::ServiceExt as _;

const KEY: &str = "info";

/// The member of semaphore's `flagSources` that this relay does not show.
const NOT_SHOWN: &str = "lastPass";

/// A clock that is one second further at each reading.
struct SteppingClock(AtomicI64);

impl Clock for SteppingClock {
    fn now(&self) -> jiff::Timestamp {
        let second = self.0.fetch_add(1, Ordering::Relaxed);
        jiff::Timestamp::from_second(second).expect("timestamp")
    }
}

fn state() -> AppState {
    let status = Arc::new(Status::new());
    status.bootstrapped();
    AppState {
        registry: Arc::new(Registry::default()),
        status,
        clock: Arc::new(FixedClock::epoch()),
        settings: Arc::new(Settings::default()),
    }
}

async fn get(state: &AppState, path: &str) -> (u16, Value) {
    let request = Request::get(path).body(Body::empty()).expect("request");
    let response = ops_router(state.clone())
        .oneshot(request)
        .await
        .expect("answer");
    let status = response.status().as_u16();
    let body = response.into_body().collect().await.expect("body");
    (
        status,
        serde_json::from_slice(&body.to_bytes()).expect("json"),
    )
}

fn place(prefix: &str) -> LaneKey {
    LaneKey::Source(SetSource {
        connection: "s".to_owned(),
        prefix: prefix.to_owned(),
    })
}

fn gather(state: &AppState, prefixes: &[&str]) -> Gather {
    let order = prefixes
        .iter()
        .enumerate()
        .map(|(index, prefix)| (place(prefix), index))
        .collect();
    Gather::new(
        Arc::clone(&state.registry),
        Arc::clone(&state.status),
        None,
        order,
    )
}

/// The flag set `name` of the file `key`, under the one test key.
fn entry(name: &str, key: &str) -> LaneEntry {
    let flags: BTreeMap<_, _> = semaffore_testhelpers::flags(
        "a:\n  variations: {on: true, off: false}\n  defaultRule: {variation: on}\n",
    )
    .expect("flags")
    .0;
    let queries = Queries::for_flags(flags.values());
    let api_key = sample_value(KEY);
    let mut entry = LaneEntry::claim(name, &[]);
    entry.state = Some(semaffore_testhelpers::flag_set(
        name.to_owned(),
        vec![ApiKey::from(api_key)],
        (flags, queries),
        "v".to_owned(),
        Arc::default(),
    ));
    entry.file = Some(("s".to_owned(), key.to_owned()));
    entry
}

fn answer(entries: Vec<LaneEntry>) -> LaneOut {
    LaneOut {
        listed: semaffore_loader::Listed::Nothing,
        entries: entries.into_iter().map(Arc::new).collect(),
        modified: BTreeMap::new(),
        unread: false,
        degraded: false,
        incomplete: false,
        missed: semaffore_loader::Missed::Place,
        coverage: Coverage::All,
        listing: Listing::Read,
        set_files: None,
        skipped: BTreeSet::new(),
        twice: Vec::new(),
        report: PlaceReport::default(),
    }
}

#[rstest]
#[tokio::test]
async fn pending_places_are_waited_for_and_the_start_is_complete() {
    let state = state();
    let gather = gather(&state, &["a/", "b/"]);
    let waiting = json!({"ready": false, "reason": "waiting-for-flag-sets"});
    let started = (200, json!({"ready": true}));
    // before any place answered
    let (_, info) = get(&state, "/info").await;
    assert_eq!(
        info["config"]["flagSources"]["waitingFor"],
        json!(["s/a/", "s/b/"])
    );
    assert_eq!(get(&state, "/readyz").await, (503, waiting.clone()));
    assert_eq!(get(&state, "/startupz").await, started);
    // one place answered, the other has not: it has not failed
    gather.publish(&place("a/"), answer(vec![entry("one", "a/1.yaml")]));
    let (_, info) = get(&state, "/info").await;
    assert_eq!(info["config"]["flagSources"]["waitingFor"], json!(["s/b/"]));
    assert_eq!(get(&state, "/readyz").await, (503, waiting));
    // nothing more to serve, so no snapshot: what is waited for and the readiness move all the same
    let published = state.registry.publications().snapshots;
    gather.publish(&place("b/"), answer(Vec::new()));
    assert_eq!(state.registry.publications().snapshots, published);
    let (_, info) = get(&state, "/info").await;
    assert_eq!(info["config"]["flagSources"].get("waitingFor"), None);
    assert_eq!(get(&state, "/readyz").await.0, 200);
}

#[rstest]
#[tokio::test]
async fn more_than_ten_pending_places_are_counted() {
    let state = state();
    let prefixes: Vec<String> = (0..12).map(|n| format!("p{n}/")).collect();
    let _gather = gather(
        &state,
        &prefixes.iter().map(String::as_str).collect::<Vec<_>>(),
    );
    let (_, info) = get(&state, "/info").await;
    let waiting = info["config"]["flagSources"]["waitingFor"]
        .as_array()
        .expect("list")
        .clone();
    assert_eq!((waiting.len(), &waiting[10]), (11, &json!("and 2 more")));
}

#[rstest]
#[tokio::test]
async fn a_restored_flag_set_is_unconfirmed_until_its_place_is_read() {
    let state = state();
    let gather = gather(&state, &["a/", "b/"]);
    let saved = entry("saved", "a/saved.yaml");
    gather.seed(
        &place("a/"),
        RestoredLane {
            out: None,
            ghosts: vec![Ghost {
                entry: saved.clone(),
                modified: None,
                connection: "s".to_owned(),
                id: set_id(Some(("s", "a/saved.yaml"))),
            }],
        },
    );
    let (_, info) = get(&state, "/info").await;
    assert_eq!(
        info["config"]["flagSources"]["restoredUnconfirmed"],
        json!(1)
    );
    // the source has what was restored: the pass changes nothing that is served, and still confirms it
    let published = state.registry.publications().snapshots;
    gather.publish(&place("a/"), answer(vec![saved]));
    assert_eq!(state.registry.publications().snapshots, published);
    let (_, info) = get(&state, "/info").await;
    assert_eq!(
        info["config"]["flagSources"].get("restoredUnconfirmed"),
        None
    );
}

#[rstest]
#[tokio::test]
async fn a_claim_that_moves_to_an_earlier_place_during_the_first_pull_is_counted() {
    let state = state();
    let gather = gather(&state, &["a/", "b/"]);
    let later = entry("one", "b/1.yaml");
    let mut earlier = later.clone();
    earlier.file = Some(("s".to_owned(), "a/1.yaml".to_owned()));
    gather.publish(&place("b/"), answer(vec![later]));
    let (_, info) = get(&state, "/info").await;
    assert_eq!(info["config"]["flagSources"].get("startClaimMoves"), None);
    // the same content from another file: no snapshot, and the move is counted
    let published = state.registry.publications().snapshots;
    gather.publish(&place("a/"), answer(vec![earlier]));
    assert_eq!(state.registry.publications().snapshots, published);
    let (_, info) = get(&state, "/info").await;
    // the name and the API key
    assert_eq!(info["config"]["flagSources"]["startClaimMoves"], json!(2));
}

fn keys(value: &Value) -> BTreeSet<String> {
    value.as_object().expect("object").keys().cloned().collect()
}

/// The keys against a copy of semaphore's model (`golden_info_model`, the properties of `ConfigInfo` and
/// `FlagSourceInfo` of its `openapi.json`): a field of semaphore that is left out when empty shows in no recorded
/// answer.
#[rstest]
#[tokio::test]
async fn info_has_the_keys_of_the_model_of_semaphore() {
    let model: BTreeMap<String, BTreeSet<String>> =
        serde_json::from_str(semaffore_testhelpers::fixtures::golden_info_model()).expect("model");
    let state = state();
    state.status.time_out_start();
    let at = Some(jiff::Timestamp::UNIX_EPOCH);
    let mut report = LoadReport::default();
    report.tally.last_pass = at;
    report.tally.last_failure = at;
    report.place.incomplete = vec![IncompleteSource {
        source: "s/a/".to_owned(),
        code: "unavailable",
        detail: String::new(),
    }];
    report.place.waiting_for = vec!["s/b/".to_owned()];
    report.place.restored_unconfirmed = 1;
    report.place.start_claim_moves = 1;
    state.status.publish_report(report);
    let (_, info) = get(&state, "/info").await;

    // left out while no read runs past its bound; the counts take a loader, so the names are compared where one is made
    // (`semaffore/tests/lanes/late_reads.rs`)
    let mut want = model["FlagSourceInfo"].clone();
    assert!(want.remove("slowReads"));
    assert!(want.remove("slowObjects"));
    assert!(want.remove(NOT_SHOWN));
    assert_eq!(keys(&info["config"]["flagSources"]), want);

    // every key of this relay is one of semaphore, and every other key of semaphore is named here
    let have = keys(&info["config"]);
    let absent: BTreeSet<String> = model["ConfigInfo"].difference(&have).cloned().collect();
    assert_eq!(have.difference(&model["ConfigInfo"]).count(), 0);
    assert_eq!(
        absent.iter().map(String::as_str).collect::<Vec<_>>(),
        [
            // features that this relay does not have
            "eventAccelerator",
            "incremental",
            "kubernetesWatches",
            // left out while empty
            "exporters",
            "lastRejected",
            "mongodbWatches",
            "requestLimits",
            "segmentBindings",
            "segmentStores",
            "unknownFields",
        ]
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>()
    );
}

/// `rules` of `/info`: left out while every rule is cheap and evaluates, then the counts and the numbers of the costly one.
#[rstest]
#[tokio::test]
async fn info_shows_the_rules_that_failed_or_were_costly() {
    let state = state();
    assert_eq!(get(&state, "/info").await.1.get("rules"), None);

    let log = state.registry.rule_failure_log();
    log.note(
        "main",
        "f",
        &[RuleFailure {
            rule_index: 0,
            limit: true,
        }],
    );
    for (steps, nodes) in [(40_000, 7), (20_000, 2_000)] {
        log.note_cost(
            "main",
            "f",
            Some(RuleCost {
                rule_index: 0,
                kind: RuleKind::JsonLogic,
                steps,
                nodes,
                most_nodes: nodes,
            }),
        );
    }

    let want = json!({"failures": 1, "overBudget": 1, "mostSteps": 40_000, "mostNodes": 2_000});
    assert_eq!(get(&state, "/info").await.1.get("rules"), Some(&want));
}

/// semaphore `addSegmentInfo`: what the segment writer's metadata says of a snapshot and of a lookup segment, a
/// format that is not read and a setting that differs included (`snapshotVersions`, `lookupVersions`).
#[rstest]
#[tokio::test]
async fn info_shows_the_writer_metadata_of_snapshot_and_lookup_segments() {
    const YAML: &str = "segments:
  - {name: s2, connection: c, mode: snapshot}
  - {name: l1, connection: c, mode: lookup}
  - {name: l2, connection: c, mode: lookup}
  - {name: plain, connection: c, mode: lookup}
";
    let store = Arc::new(MemoryStore::new());
    let found = |mode: &str| {
        MetaRead::Found(SdkMeta {
            version: Some(3),
            updated_at: None,
            members: None,
            pending: false,
            writer: WriterHints {
                mode: Some(mode.to_owned()),
                ..WriterHints::default()
            },
        })
    };
    for (name, read) in [
        ("s2", MetaRead::Unsupported(Some(2), false)),
        ("l1", MetaRead::Unsupported(Some(2), false)),
        ("l2", found("snapshot")),
    ] {
        store.put_meta(&meta_key("", name), read);
    }
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default(),
        stores: BTreeMap::from([("c".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
    };
    let file = semaffore_testhelpers::segments_file(YAML);
    let document = semaffore_testhelpers::segments_document(&file).expect("segments");
    let segments = setup.build(&document.segments);
    for connection in segments.meta_connections() {
        semaffore_testhelpers::watch_pass(&segments, &connection, Due::ALL, None).await;
    }
    segments.refresh().await;

    let state = state();
    let gather = gather(&state, &["a/"]);
    let mut served = entry("one", "a/1.yaml");
    served.state.as_mut().expect("state").segments = Some(SegmentsHandle(Arc::new(segments)));
    gather.publish(&place("a/"), answer(vec![served]));
    let (_, info) = get(&state, "/info").await;
    let states = &info["config"]["flagSets"][0]["segments"]["dynamicStates"];
    let unsupported = json!({"format": "2", "formatUnsupported": true, "version": 0, "pending": false, "stale": false});
    assert_eq!(
        states["snapshots"],
        json!([{"name": "s2", "sdk": unsupported}]),
        "{info}"
    );
    assert_eq!(
        states["lookups"],
        json!([
            {"name": "l1", "versionSource": "sdk", "sdk": unsupported},
            {"name": "l2", "versionSource": "sdk", "sdk": {
                "format": "1", "formatUnsupported": false, "version": 3, "pending": false, "stale": false,
                "mismatches": [{"field": "mode", "writer": "snapshot", "relay": "lookup"}],
            }},
        ]),
        "{info}"
    );
}

/// What `/info` says of the segments of `yaml`, their metadata read and their sets refreshed.
async fn dynamic_states(yaml: &str, metas: &[(&str, MetaRead)]) -> Value {
    let store = Arc::new(MemoryStore::new());
    for (name, read) in metas {
        store.put_meta(&meta_key("", name), read.clone());
    }
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default(),
        stores: BTreeMap::from([("c".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
    };
    let file = semaffore_testhelpers::segments_file(yaml);
    let document = semaffore_testhelpers::segments_document(&file).expect("segments");
    let segments = setup.build(&document.segments);
    for connection in segments.meta_connections() {
        semaffore_testhelpers::watch_pass(&segments, &connection, Due::ALL, None).await;
    }
    segments.refresh().await;

    let state = state();
    let gather = gather(&state, &["a/"]);
    let mut served = entry("one", "a/1.yaml");
    served.state.as_mut().expect("state").segments = Some(SegmentsHandle(Arc::new(segments)));
    gather.publish(&place("a/"), answer(vec![served]));
    let (_, info) = get(&state, "/info").await;
    info["config"]["flagSets"][0]["segments"]["dynamicStates"].clone()
}

/// semaphore `snapshotStatus` and `lookupVersions`: a definition that declares a version keeps its source and shows the
/// writer's metadata all the same; without metadata there is no `sdk`, and a lookup segment is not listed.
#[rstest]
#[case::lookup_version_key("lookup", "version: {key: ver}", Some("key"))]
#[case::lookup_version_value("lookup", "version: {value: '1'}", None)]
// no cache entry to drop: the key is not read
#[case::lookup_version_key_without_a_cache(
    "lookup",
    "version: {key: ver}, lru: {enabled: false}",
    None
)]
#[case::snapshot_version_key("snapshot", "version: {key: ver}", Some("key"))]
#[case::snapshot_version_value("snapshot", "version: {value: '1'}", None)]
#[tokio::test]
async fn a_declared_version_does_not_hide_the_writer_metadata(
    #[case] mode: &str,
    #[case] declared: &str,
    #[case] source: Option<&str>,
) {
    let written = MetaRead::Found(SdkMeta {
        version: Some(3),
        updated_at: Some("2026-12-20T10:00:00Z".to_owned()),
        members: Some(7),
        pending: true,
        writer: WriterHints {
            mode: Some(mode.to_owned()),
            normalize: Some("trimLower".to_owned()),
            ..WriterHints::default()
        },
    });
    let sdk = json!({
        "updatedAt": "2026-12-20T10:00:00Z", "members": 7, "format": "1", "version": 3,
        "pending": true, "stale": false, "formatUnsupported": false,
        "mismatches": [{"field": "normalize", "writer": "trimLower", "relay": "none"}],
    });
    let yaml = format!("segments:\n  - {{name: s, connection: c, mode: {mode}, {declared}}}\n");
    let list = if mode == "lookup" {
        "lookups"
    } else {
        "snapshots"
    };
    let mut row = json!({"name": "s"});
    if let Some(source) = source {
        row["versionSource"] = json!(source);
    }

    let absent = dynamic_states(&yaml, &[]).await;
    let listed = (mode == "snapshot").then(|| json!([row.clone()]));
    assert_eq!(absent.get(list), listed.as_ref(), "{absent}");

    row["sdk"] = sdk;
    let found = dynamic_states(&yaml, &[("s", written)]).await;
    assert_eq!(found[list], json!([row]), "{found}");
}

/// semaphore `followDefMeta`: where a lookup segment's version comes from is told by its definition, not by what the
/// metadata holds; a segment with no cache has none to follow.
#[rstest]
#[case::with_a_cache("", Some("sdk"))]
#[case::without_a_cache(", lru: {enabled: false}", None)]
#[tokio::test]
async fn a_lookup_segment_with_no_declared_version_follows_the_metadata_only_with_a_cache(
    #[case] settings: &str,
    #[case] source: Option<&str>,
) {
    // the pending mark of the writer is told beside the format that is not read (semaphore `decodeMeta`)
    let unsupported = json!({"format": "2", "formatUnsupported": true, "version": 0, "pending": true, "stale": false});
    let mut row = json!({"name": "s", "sdk": unsupported});
    if let Some(source) = source {
        row["versionSource"] = json!(source);
    }
    let yaml = format!("segments:\n  - {{name: s, connection: c, mode: lookup{settings}}}\n");
    let states = dynamic_states(&yaml, &[("s", MetaRead::Unsupported(Some(2), true))]).await;
    assert_eq!(states["lookups"], json!([row]), "{states}");
}

/// A hash that cannot be used lists the segment with the reason, an addition of this relay.
#[rstest]
#[case::snapshot("snapshot", "snapshots")]
#[case::lookup("lookup", "lookups")]
#[tokio::test]
async fn metadata_that_cannot_be_used_is_told_with_the_segment(
    #[case] mode: &str,
    #[case] list: &str,
) {
    let yaml = format!("segments:\n  - {{name: s, connection: c, mode: {mode}}}\n");
    let by_hand = MetaRead::Bad(MetaFault::Missing(vec!["updatedAt", "layout", "mode"]));
    let states = dynamic_states(&yaml, &[("s", by_hand)]).await;
    let mut row = json!({"name": "s", "metadataError": "missing updatedAt, layout, mode"});
    if mode == "lookup" {
        row["versionSource"] = json!("sdk");
    }
    assert_eq!(states[list], json!([row]), "{states}");
}

/// The counts and the last error of each source, and the file of each flag set.
#[rstest]
#[tokio::test]
async fn each_source_is_told_with_its_passes_and_each_flag_set_with_its_file() {
    let state = state();
    let gather = gather(&state, &["a/", "b/"]).with_clock(Some(Arc::new(FixedClock::epoch())));
    gather.publish(&place("a/"), answer(vec![entry("one", "a/1.yaml")]));
    let mut failed = answer(Vec::new());
    failed.incomplete = true;
    failed.unread = true;
    failed.listing = Listing::Failed;
    failed.report.listing_error = Some("cannot list s: source failed: unreachable".to_owned());
    gather.publish(&place("b/"), failed);

    let (_, info) = get(&state, "/info").await;
    assert_eq!(
        info["config"]["flagSources"]["sources"],
        json!([
            {"source": "s/a/", "passes": 1, "failures": 0},
            {"source": "s/b/", "passes": 0, "failures": 1, "lastErrorAt": "1970-01-01T00:00:00Z",
                "lastError": "cannot list s: source failed: unreachable"},
        ])
    );
    assert_eq!(info["config"]["flagSets"][0]["file"], json!("s/a/1.yaml"));
}

/// What one pass of a place lacks: a source it cannot list, a connection it cannot read.
type Pass = (&'static str, bool, Option<&'static str>);

/// semaphore `Source.Stats` and `troubleOf`: the error of the flag sources is that of the place that failed last (of
/// equal times the later one), with everything that place could not list or read, in order.
#[rstest]
#[case::two_places_name_one_connection_the_line_of_the_one_that_failed_last(
    &[("a/", false, Some("down")), ("b/", false, Some("reset"))],
    "cannot read the connection \"s\": the store could not be read now (reset)"
)]
#[case::the_earlier_place_failed_after_the_later_one(
    &[("b/", false, Some("reset")), ("a/", true, None)],
    "cannot list s/a/: unavailable"
)]
#[case::one_place_lacks_both(
    &[("a/", true, Some("down"))],
    "cannot list s/a/: unavailable; cannot read the connection \"s\": the store could not be read now (down)"
)]
#[tokio::test]
async fn the_last_error_of_the_flag_sources_is_all_that_the_last_failed_place_lacks(
    #[case] passes: &[Pass],
    #[case] want: &str,
) {
    let state = state();
    let clock = Arc::new(SteppingClock(AtomicI64::new(0)));
    let gather = gather(&state, &["a/", "b/"]).with_clock(Some(clock));
    for &(prefix, unlisted, unread) in passes {
        let mut failed = answer(Vec::new());
        if unlisted {
            failed.incomplete = true;
            failed.report.incomplete = vec![IncompleteSource {
                source: format!("s/{prefix}"),
                code: "unavailable",
                detail: String::new(),
            }];
        }
        failed.report.unread_connections = unread
            .map(|detail| {
                format!(
                    "cannot read the connection \"s\": the store could not be read now ({detail})"
                )
            })
            .into_iter()
            .collect();
        gather.publish(&place(prefix), failed);
    }

    let (_, info) = get(&state, "/info").await;
    let sources = &info["config"]["flagSources"];
    assert_eq!(
        sources["lastError"],
        json!(format!("polling: pass failed: {want}"))
    );
    let places = sources["sources"].as_array().expect("sources");
    let latest = places
        .iter()
        .filter_map(|at| at["lastErrorAt"].as_str())
        .max();
    assert_eq!(sources["lastErrorAt"].as_str(), latest);
}

/// A pass that the start bound cut did not read all of its source: no good pass of it.
#[rstest]
#[tokio::test]
async fn a_pass_cut_at_the_start_bound_is_no_good_pass_of_its_source() {
    let state = state();
    let gather = gather(&state, &["a/"]).with_clock(Some(Arc::new(FixedClock::epoch())));
    let mut cut = answer(Vec::new());
    cut.report.start_cut = Some(vec![("s".to_owned(), 1)]);
    gather.publish(&place("a/"), cut);
    let (_, info) = get(&state, "/info").await;
    let source = &info["config"]["flagSources"]["sources"][0];
    assert_eq!(
        (
            &source["passes"],
            &source["failures"],
            state.status.report().sources[0].last_pass
        ),
        (&json!(0), &json!(1), None)
    );
}

/// The digest is of the content alone: a second read of the same files shows the same one.
#[rstest]
#[tokio::test]
async fn info_shows_the_content_digest_of_each_flag_set() {
    let state = state();
    let gather = gather(&state, &["a/"]);
    let read = || answer(vec![entry("one", "a/1.yaml")]);
    gather.publish(&place("a/"), read());
    let (_, first) = get(&state, "/info").await;
    gather.publish(&place("a/"), read());
    let (_, second) = get(&state, "/info").await;
    let digest = first["flagsetDigests"]["one"].as_str().map(str::len);
    assert_eq!(digest, Some(64));
    assert_eq!(first["flagsetDigests"], second["flagsetDigests"]);
}

#[rstest]
#[tokio::test]
async fn the_dropped_log_lines_are_told_by_a_relay_that_counts_them() {
    let state = state();
    let (_, info) = get(&state, "/info").await;
    assert_eq!(info["config"].get("droppedLogLines"), None);

    state.status.set_line_drops(LineDrops::new(Arc::new(|| 12)));

    let (_, info) = get(&state, "/info").await;
    assert_eq!(info["config"]["droppedLogLines"], 12);
}

/// An operator sees on `/info` that a pass with nothing changed publishes no snapshot and rebuilds no flag set.
#[rstest]
#[tokio::test]
async fn info_counts_what_was_published() {
    struct Case {
        name: &'static str,
        read: LaneEntry,
        want: (u64, u64),
    }
    let first = entry("one", "a/1.yaml");
    let cases = [
        Case {
            name: "the first read",
            read: first.clone(),
            want: (1, 1),
        },
        Case {
            name: "the pass reads the same",
            read: first,
            want: (1, 1),
        },
        Case {
            name: "the flag set was built again",
            read: entry("one", "a/1.yaml"),
            want: (2, 2),
        },
    ];
    let state = state();
    let gather = gather(&state, &["a/"]);
    for case in cases {
        gather.publish(&place("a/"), answer(vec![case.read]));
        let (_, info) = get(&state, "/info").await;
        let (snapshots, rebuilt) = case.want;
        assert_eq!(
            info["publications"],
            json!({"snapshots": snapshots, "setsRebuilt": rebuilt}),
            "{}",
            case.name
        );
    }
}

/// The members of `value`, at any depth, whose name holds `pass` and whose value is not a number.
fn pass_members(value: &Value) -> Vec<String> {
    match value {
        Value::Object(map) => map
            .iter()
            .flat_map(|(name, child)| {
                let told = name.to_lowercase().contains("pass") && !child.is_number();
                told.then(|| name.clone())
                    .into_iter()
                    .chain(pass_members(child))
            })
            .collect(),
        Value::Array(items) => items.iter().flat_map(pass_members).collect(),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => Vec::new(),
    }
}

/// Every time and count of the flag sources and of one source is set, so that nothing is left out as empty.
#[rstest]
#[tokio::test]
async fn no_member_of_a_full_info_answer_holds_pass_but_a_count() {
    let state = state();
    state.status.time_out_start();
    let at = Some(jiff::Timestamp::UNIX_EPOCH);
    let mut report = LoadReport::default();
    report.tally.passes = 1;
    report.tally.failures = 1;
    report.tally.last_pass = at;
    report.tally.last_failure = at;
    report.place.incomplete = vec![IncompleteSource {
        source: "s/a/".to_owned(),
        code: "unavailable",
        detail: String::new(),
    }];
    report.place.waiting_for = vec!["s/b/".to_owned()];
    report.sources = vec![SourceReport {
        source: "s/a/".to_owned(),
        passes: 1,
        failures: 1,
        last_pass: at,
        last_error_at: at,
        last_error: Some("unreachable".to_owned()),
    }];
    state.status.publish_report(report);

    let (_, info) = get(&state, "/info").await;

    assert_eq!(
        info["config"]["flagSources"]["sources"][0]["passes"],
        json!(1)
    );
    assert_eq!(pass_members(&info), Vec::<String>::new());
}

#[rstest::rstest]
#[case::no_flag_set(&[], &[])]
#[case::one(&["one"], &["one"])]
#[case::a_second_set_under_the_same_key_is_left_out(&["one", "two"], &["one"])]
fn config_info(#[case] names: &[&str], #[case] want: &[&str]) {
    let state = state();
    let gather = gather(&state, &["a/"]);
    let sets = names.iter().map(|name| entry(name, name)).collect();
    gather.publish(&place("a/"), answer(sets));
    let now = jiff::Timestamp::UNIX_EPOCH;
    let got = semaffore_http::config_info(&state.status, &state.registry.load(), now);
    let got = serde_json::to_value(got).expect("json");
    let shown: Vec<&str> = got["flagSets"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|set| set["name"].as_str())
        .collect();
    assert_eq!(shown, want);
}

/// A public flag set `name` with one flag of that key, whose rule is the same text in every set.
fn shared_rule_files(files: &ScriptedSource, name: &str) {
    files.put(
        &format!("sets/{name}.yaml"),
        &format!("public: true\nflags:\n  - {{key: flags/{name}.yaml}}\n"),
    );
    files.put(
        &format!("flags/{name}.yaml"),
        &format!(
            "{name}:\n  variations: {{off: false, on: true}}\n  targeting:\n    \
             - {{query: 'key eq \"user-1\"', variation: on}}\n  defaultRule: {{variation: off}}\n"
        ),
    );
}

#[rstest]
#[case::one_flag_set(&["t"], &[], 1)]
#[case::three_flag_sets_with_one_rule_text(&["t", "u", "v"], &[], 1)]
#[case::one_flag_set_still_names_the_text(&["t", "u"], &["t"], 1)]
#[case::every_flag_set_that_named_the_text_is_removed(&["t", "u"], &["t", "u"], 0)]
#[tokio::test]
async fn info_counts_the_held_query_texts(
    #[case] loaded: &[&str],
    #[case] removed: &[&str],
    #[case] want: u64,
) {
    let state = state();
    let files = Arc::new(ScriptedSource::default());
    for name in loaded {
        shared_rule_files(&files, name);
    }
    let config = LoaderConfig {
        unusable: BTreeMap::new(),
        set_sources: vec![SetSource {
            connection: "c".to_owned(),
            prefix: "sets/".to_owned(),
        }],
        default_set: None,
    };
    let source: Arc<dyn Source> = Arc::<ScriptedSource>::clone(&files);
    let mut relay = Steps::new(Loader::new(
        config,
        BTreeMap::from([("c".to_owned(), source)]),
        Arc::clone(&state.registry),
        Arc::clone(&state.status),
    ));
    relay.pass().await;
    for name in removed {
        files.remove(&format!("sets/{name}.yaml"));
        files.remove(&format!("flags/{name}.yaml"));
    }
    // the pass that sees a removal publishes without it; the next one finds what nothing holds
    relay.pass().await;
    relay.pass().await;

    let (_, info) = get(&state, "/info").await;

    assert_eq!(info["heldQueryTexts"], json!(want));
}
