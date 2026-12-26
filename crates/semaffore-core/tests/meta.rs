//! The metadata convention of the segment writer (`{name}:meta`), as semaphore's `valkeysegment.RefreshMeta` and
//! `resolver.RefreshVersions` follow it: one call for all segments of a connection, a changed version makes a snapshot
//! pull again and a lookup segment forget its cached answers, no metadata means unmanaged, a declared version wins,
//! a failed read marks the metadata stale and keeps what was read, a denied read turns the following off.

use semaffore_testhelpers::watch_pass;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use semaffore_core::{MetaRead, SdkMeta, SegmentSetup, Segments, Store, Trace, meta_key};
use semaffore_rules::SegmentLookup as _;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_rules::SegmentStatus;
use semaffore_testhelpers::{ManualTicker, MemoryStore, wait_until};

const SET: &str = "semaphore:segment:{s}";
const META: &str = "semaphore:segment:{s}:meta";

#[cfg(test)]
fn rig(yaml: &str, store: &Arc<MemoryStore>) -> (Segments, Arc<ManualTicker>) {
    let clock = Arc::new(ManualTicker::default());
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(store);
    let setup = SegmentSetup {
        states: semaffore_core::ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let doc = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
        .unwrap();
    (setup.build(&doc.segments), clock)
}

async fn ask(segments: &Segments, name: &str, id: &str) -> SegmentState {
    let got = segments.prefetch_traced(&[(name, id)], &Trace::off()).await;
    semaffore_rules::SegmentLookup::state(
        &got,
        name,
        Some(&serde_json::Value::String(id.to_owned())),
    )
}

fn announced(version: i64) -> MetaRead {
    MetaRead::Found(SdkMeta {
        version: Some(version),
        updated_at: Some("2026-12-20T10:00:00Z".to_owned()),
        members: Some(1),
        pending: false,
        writer: semaffore_core::WriterHints::default(),
    })
}

const SNAPSHOT: &str = "segments:\n  - {name: s, connection: v, mode: snapshot}\n";
const LOOKUP: &str = "segments:\n  - {name: s, connection: v, mode: lookup, lru: {hold: false}}\n";

#[test]
fn the_metadata_key_is_the_one_semaphore_makes() {
    // `redisproto/defaultkey_test.go`: the default prefix and an own prefix
    assert_eq!(meta_key("", "vip"), "semaphore:segment:{vip}:meta");
    assert_eq!(meta_key("p:", "vip"), "p:{vip}:meta");
}

#[tokio::test]
async fn a_snapshot_pulls_again_when_the_metadata_version_changes() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_meta(META, announced(1));
    let (segments, _) = rig(SNAPSHOT, &store);
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(segments.stats().snapshot_loads, 1);
    // the same version: no pull, even though the set changed
    store.put_set(SET, &["alice", "dora"]);
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(segments.stats().snapshot_loads, 1);
    assert_eq!(ask(&segments, "s", "dora").await, NotMember);
    // a new version: pulled
    store.put_meta(META, announced(2));
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(segments.stats().snapshot_loads, 2);
    assert_eq!(ask(&segments, "s", "dora").await, Member);
    // the same counter with another time of change (a record written again) is a change too
    store.put_meta(
        META,
        MetaRead::Found(SdkMeta {
            version: Some(2),
            updated_at: Some("2026-12-20T11:00:00Z".to_owned()),
            members: None,
            pending: false,
            writer: semaffore_core::WriterHints::default(),
        }),
    );
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(segments.stats().snapshot_loads, 3);
}

#[tokio::test]
async fn no_metadata_is_unmanaged_and_behaves_as_before() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    let (segments, _) = rig(SNAPSHOT, &store);
    // absent: read in full at every refresh (a snapshot with no version)
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(segments.stats().snapshot_loads, 2);
    assert_eq!(segments.meta_of("s"), None);
    // only the pending mark (written for the first time): nothing announced, pulled every time
    store.put_meta(
        META,
        MetaRead::Found(SdkMeta {
            version: None,
            updated_at: None,
            members: None,
            pending: true,
            writer: semaffore_core::WriterHints::default(),
        }),
    );
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(segments.stats().snapshot_loads, 3);
    assert!(segments.meta_of("s").unwrap().meta.pending);
    // a hash that cannot be decoded is read as absent
    store.put_meta(META, MetaRead::Bad);
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(segments.stats().snapshot_loads, 4);
    assert_eq!(segments.meta_of("s"), None);
}

#[tokio::test]
async fn a_declared_version_wins_over_the_convention() {
    use semaffore_core::VersionSource;
    struct Row {
        name: &'static str,
        yaml: &'static str,
        // what `/info` says the version comes from: never the metadata
        snapshots: Vec<VersionSource>,
        lookups: Vec<VersionSource>,
    }
    let rows = [
        Row {
            name: "snapshot with version.key",
            snapshots: vec![VersionSource::Key],
            lookups: Vec::new(),
            yaml: "segments:\n  - {name: s, connection: v, mode: snapshot, version: {key: ver}}\n",
        },
        Row {
            name: "snapshot with version.value",
            snapshots: vec![VersionSource::Unversioned],
            lookups: Vec::new(),
            yaml: "segments:\n  - {name: s, connection: v, mode: snapshot, version: {value: '1'}}\n",
        },
        Row {
            name: "lookup with version.key",
            snapshots: Vec::new(),
            lookups: vec![VersionSource::Key],
            yaml: "segments:\n  - {name: s, connection: v, mode: lookup, version: {key: ver}}\n",
        },
        Row {
            name: "lookup with version.value",
            snapshots: Vec::new(),
            lookups: vec![VersionSource::Unversioned],
            yaml: "segments:\n  - {name: s, connection: v, mode: lookup, version: {value: '1'}}\n",
        },
    ];
    for row in rows {
        let store = Arc::new(MemoryStore::new());
        store.put_set(SET, &["alice"]);
        store.put_meta(META, announced(1));
        let (segments, _) = rig(row.yaml, &store);
        store.put_version("ver", "1");
        assert_eq!(pass(&segments).await, 0, "{}", row.name);
        assert_eq!(ask(&segments, "s", "alice").await, Member, "{}", row.name);
        // the metadata is read, so that the format and the writer's settings are known (semaphore `metaKeyOf`)
        assert_eq!(
            segments.meta_of("s").and_then(|status| status.meta.version),
            Some(1),
            "{}",
            row.name
        );
        // `/info` does not call it the source of the version
        let info = segments.info();
        let sources = |states: &[semaffore_core::SnapshotState]| -> Vec<VersionSource> {
            states.iter().map(|state| state.source.clone()).collect()
        };
        assert_eq!(sources(&info.snapshots), row.snapshots, "{}", row.name);
        assert_eq!(sources(&info.lookups), row.lookups, "{}", row.name);
        // and it is no version: a change of it alone drops nothing and pulls nothing
        store.put_set(SET, &["bob"]);
        store.put_meta(META, announced(2));
        let loads = segments.stats().snapshot_loads;
        assert_eq!(pass(&segments).await, 0, "{}", row.name);
        // a snapshot with a fixed value is read in full at every pass
        if row.name != "snapshot with version.value" {
            assert_eq!(segments.stats().snapshot_loads, loads, "{}", row.name);
            assert_eq!(ask(&segments, "s", "alice").await, Member, "{}", row.name);
        }
    }
}

/// Go reads the metadata of every segment, so a set in a format that is not read is not asked, whatever version the
/// definition declares.
#[tokio::test]
async fn a_declared_version_does_not_hide_an_unsupported_format() {
    let rows = [
        "segments:\n  - {name: s, connection: v, mode: snapshot, onError: unknown, version: {key: ver}}\n",
        "segments:\n  - {name: s, connection: v, mode: snapshot, onError: unknown, version: {value: '1'}}\n",
        "segments:\n  - {name: s, connection: v, mode: lookup, onError: unknown, version: {key: ver}}\n",
        "segments:\n  - {name: s, connection: v, mode: lookup, onError: unknown, version: {value: '1'}}\n",
    ];
    for yaml in rows {
        let store = Arc::new(MemoryStore::new());
        store.put_set(SET, &["alice"]);
        store.put_version("ver", "1");
        store.put_meta(META, MetaRead::Unsupported(Some(9)));
        let (segments, _) = rig(yaml, &store);
        pass(&segments).await;
        let got = segments
            .prefetch_traced(&[("s", "alice")], &Trace::off())
            .await;
        let state = semaffore_rules::SegmentLookup::state(
            &got,
            "s",
            Some(&serde_json::Value::String("alice".to_owned())),
        );
        assert_eq!(state, SegmentState::Unknown, "{yaml}");
    }
}

#[tokio::test]
async fn all_segments_of_a_connection_are_read_in_one_call() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_set("semaphore:segment:{a}", &["x"]);
    store.put_meta(META, announced(1));
    let yaml = "segments:\n  - {name: s, connection: v, mode: snapshot}\n  - {name: a, connection: v, mode: snapshot}\n  - {name: l, connection: v, mode: lookup}\n  - {name: b, connection: v, mode: lookup}\n";
    let (segments, _) = rig(yaml, &store);
    for round in 1..=3_u64 {
        assert_eq!(pass(&segments).await, 0);
        assert_eq!(store.meta_calls(), round);
        assert_eq!(segments.stats().meta_reads, round);
    }
}

#[tokio::test]
async fn a_lookup_forgets_its_answers_when_the_version_changes() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_meta(META, announced(1));
    let (segments, _) = rig(LOOKUP, &store);
    pass(&segments).await;
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    let trips = segments.stats().round_trips;
    // cached: no call, also after a refresh that reads the same version
    pass(&segments).await;
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    assert_eq!(segments.stats().round_trips, trips);
    // the writer removes alice and announces: the next answer is read again
    store.put_set(SET, &["bob"]);
    store.put_meta(META, announced(2));
    pass(&segments).await;
    assert_eq!(ask(&segments, "s", "alice").await, NotMember);
    assert_eq!(segments.stats().round_trips, trips + 1);
    // a followed version that is gone drops the answers once
    store.put_set(SET, &["alice"]);
    store.remove_meta(META);
    pass(&segments).await;
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    let trips = segments.stats().round_trips;
    pass(&segments).await;
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    assert_eq!(
        segments.stats().round_trips,
        trips,
        "unmanaged: ttl bounds it"
    );
}

#[tokio::test]
async fn a_failed_read_marks_the_metadata_stale_and_keeps_the_set() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_meta(META, announced(1));
    let (segments, _) = rig(SNAPSHOT, &store);
    assert_eq!(pass(&segments).await, 0);
    assert!(!segments.meta_of("s").unwrap().stale);
    store.set_down(true);
    store.put_meta(META, announced(2));
    assert_eq!(pass(&segments).await, 1);
    let status = segments.meta_of("s").unwrap();
    assert!(status.stale);
    assert_eq!(status.meta.version, Some(1), "the last good read");
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    store.set_down(false);
    assert_eq!(pass(&segments).await, 0);
    let status = segments.meta_of("s").unwrap();
    assert!(!status.stale);
    assert_eq!(status.meta.version, Some(2));
    // one key that failed while the call worked
    store.put_meta(META, MetaRead::Failed);
    assert_eq!(pass(&segments).await, 1);
    assert!(segments.meta_of("s").unwrap().stale);
}

#[tokio::test]
async fn a_denied_read_turns_the_following_off_and_tries_again_later() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_meta(META, MetaRead::Denied);
    let (segments, clock) = rig(SNAPSHOT, &store);
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(store.meta_calls(), 1);
    assert_eq!(segments.stats().snapshot_loads, 1);
    // off: no read, the snapshot is read in full every refresh
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(store.meta_calls(), 1);
    assert_eq!(segments.stats().snapshot_loads, 2);
    // after a minute it is tried; still denied: the wait doubles
    clock.advance(Duration::from_secs(60));
    pass(&segments).await;
    assert_eq!(store.meta_calls(), 2);
    clock.advance(Duration::from_secs(60));
    pass(&segments).await;
    assert_eq!(store.meta_calls(), 2);
    clock.advance(Duration::from_secs(60));
    // allowed again: followed
    store.put_meta(META, announced(1));
    pass(&segments).await;
    assert_eq!(store.meta_calls(), 3);
    assert_eq!(segments.meta_of("s").unwrap().meta.version, Some(1));
}

/// One watcher tick and one flag pass, as the relay runs them (the metadata is read off the flag pass).
async fn pass(segments: &Segments) -> usize {
    let mut unread = 0_usize;
    for connection in segments.meta_connections() {
        unread = unread.saturating_add(
            watch_pass(segments, &connection, semaffore_core::Due::ALL, None).await,
        );
    }
    unread.saturating_add(segments.refresh().await)
}

#[tokio::test]
async fn an_unsupported_format_keeps_the_last_snapshot_and_is_told_once_until_it_recovers() {
    let logs = semaffore_testhelpers::capture_logs();
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_meta(META, announced(1));
    let (segments, _) = rig(SNAPSHOT, &store);
    assert_eq!(pass(&segments).await, 0);
    store.put_meta(META, MetaRead::Unsupported(Some(2)));
    store.put_set(SET, &["dora"]);
    for round in 0..2 {
        assert_eq!(pass(&segments).await, 0, "round {round}");
        assert_eq!(ask(&segments, "s", "alice").await, Member, "round {round}");
        assert_eq!(
            ask(&segments, "s", "dora").await,
            NotMember,
            "round {round}"
        );
    }
    assert_eq!(segments.stats().snapshot_loads, 1, "not pulled");
    let told = |line: &str| logs.text().matches(line).count();
    assert_eq!(told("a segment uses an unsupported metadata format"), 1);
    store.put_meta(META, announced(2));
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(ask(&segments, "s", "dora").await, Member);
    assert_eq!(told("a segment metadata format is supported again"), 1);
}

#[tokio::test]
async fn an_unsupported_format_stops_lookups_without_a_store_call_and_drops_cached_answers() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    let yaml = "segments:\n  - {name: s, connection: v, mode: lookup, onError: unknown, lru: {hold: false}}\n";
    let (segments, _) = rig(yaml, &store);
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    store.put_meta(META, MetaRead::Unsupported(None));
    assert_eq!(pass(&segments).await, 0);
    let calls = store.calls();
    assert_eq!(ask(&segments, "s", "alice").await, SegmentState::Unknown);
    assert_eq!(store.calls(), calls, "nothing is asked");
    assert_eq!(segments.info().store_error, 1, "told as not healthy");
    store.remove_meta(META);
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(ask(&segments, "s", "alice").await, Member);
}

#[tokio::test]
async fn writer_settings_that_differ_are_told_once_and_shown_until_they_match() {
    let logs = semaffore_testhelpers::capture_logs();
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    let written = |version: i64, mode: &str, normalize: &str, max: i64| {
        let MetaRead::Found(mut meta) = announced(version) else {
            unreachable!()
        };
        meta.writer.format = Some("1".to_owned());
        meta.writer.layout = Some("set".to_owned());
        meta.writer.mode = Some(mode.to_owned());
        meta.writer.normalize = Some(normalize.to_owned());
        meta.writer.max_id_bytes = Some(max);
        MetaRead::Found(meta)
    };
    store.put_meta(META, written(1, "lookup", "shout", 7));
    let (segments, _) = rig(SNAPSHOT, &store);
    let told = |line: &str| logs.text().matches(line).count();
    for _ in 0..2 {
        assert_eq!(pass(&segments).await, 0);
    }
    assert_eq!(
        told("a segment writer setting differs"),
        1,
        "{}",
        logs.text()
    );
    assert!(
        logs.text()
            .contains("maxIdBytes:7!=512,mode:lookup!=snapshot,normalize:invalid!=none"),
        "{}",
        logs.text()
    );
    let shown = segments.info().snapshots.remove(0);
    assert_eq!(shown.mismatches.len(), 3);
    assert_eq!(shown.unsupported, None);
    store.put_meta(META, written(2, "snapshot", "none", 512));
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(told("segment writer settings match"), 1);
    assert_eq!(segments.info().snapshots.remove(0).mismatches, []);
    // a format that is not read is shown with its label
    store.put_meta(META, MetaRead::Unsupported(Some(2)));
    assert_eq!(pass(&segments).await, 0);
    let shown = segments.info().snapshots.remove(0);
    assert_eq!(shown.unsupported, Some(("2".to_owned(), false)));
}

async fn status(segments: &Segments) -> SegmentStatus {
    let alice = serde_json::Value::String("alice".to_owned());
    let got = segments
        .prefetch_traced(&[("s", "alice")], &Trace::off())
        .await;
    got.answer("s", Some(&alice)).status
}

#[tokio::test]
async fn a_pull_that_a_change_of_format_overtakes_publishes_nothing() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_meta(META, announced(1));
    let yaml = "segments:\n  - {name: s, connection: v, mode: snapshot, onError: unknown}\n";
    let segments = Arc::new(rig(yaml, &store).0);
    segments.follow_meta().await;
    store.hold_back();
    let pull = tokio::spawn({
        let segments = Arc::clone(&segments);
        async move { segments.refresh().await }
    });
    let pulling = async || store.set_reads() == 1;
    assert!(wait_until(Duration::from_millis(1), Duration::from_secs(10), pulling).await);
    store.put_meta(META, MetaRead::Unsupported(Some(2)));
    segments.follow_meta().await;
    store.let_go();
    assert_eq!(pull.await.unwrap(), 1, "the pull fails");
    assert_eq!(ask(&segments, "s", "alice").await, SegmentState::Unknown);
}

#[tokio::test]
async fn a_loaded_snapshot_is_stale_as_soon_as_its_format_is_found_unsupported() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_meta(META, announced(1));
    let (segments, _) = rig(SNAPSHOT, &store);
    segments.follow_meta().await;
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(status(&segments).await, SegmentStatus::Healthy);
    store.put_meta(META, MetaRead::Unsupported(Some(2)));
    // the read of a build: no watcher pass follows it
    segments.follow_meta().await;
    assert_eq!(status(&segments).await, SegmentStatus::Stale);
    assert_eq!(ask(&segments, "s", "alice").await, Member);
}

#[tokio::test]
async fn an_unsupported_format_stops_a_lookup_that_has_no_cache_too() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    let yaml = "segments:\n  - {name: s, connection: v, mode: lookup, onError: unknown, lru: {enabled: false}}\n";
    let (segments, _) = rig(yaml, &store);
    store.put_meta(META, MetaRead::Unsupported(Some(2)));
    assert_eq!(pass(&segments).await, 0);
    let calls = store.calls();
    assert_eq!(ask(&segments, "s", "alice").await, SegmentState::Unknown);
    assert_eq!(store.calls(), calls, "nothing is asked");
}
