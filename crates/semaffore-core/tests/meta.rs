//! The metadata convention of the segment writer (`{name}:meta`), as semaphore's `valkeysegment.RefreshMeta` and
//! `resolver.RefreshVersions` follow it: one call for all segments of a connection, a changed version makes a snapshot
//! pull again and a lookup segment forget its cached answers, no metadata means unmanaged, a declared version wins,
//! a failed read marks the metadata stale and keeps what was read, a denied read turns the following off.

use semaffore_testhelpers::watch_pass;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use semaffore_config::SegmentsDocument;
use semaffore_core::segments::{MetaRead, SdkMeta, SegmentSetup, Segments, Store, meta_key};
use semaffore_core::trace::Trace;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::{ManualTicker, MemoryStore};

const SET: &str = "semaphore:segment:{s}";
const META: &str = "semaphore:segment:{s}:meta";

#[cfg(test)]
fn rig(yaml: &str, store: &Arc<MemoryStore>) -> (Segments, Arc<ManualTicker>) {
    let clock = Arc::new(ManualTicker::default());
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(store);
    let setup = SegmentSetup {
        states: semaffore_core::segments::ConnStates::default(),
        call: semaffore_core::segments::CallBound::default(),
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let doc = SegmentsDocument::from_yaml(&semaffore_testhelpers::segments_file(yaml)).unwrap();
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
    struct Row {
        name: &'static str,
        yaml: &'static str,
    }
    let rows = [
        Row {
            name: "snapshot with version.key",
            yaml: "segments:\n  - {name: s, connection: v, mode: snapshot, version: {key: ver}}\n",
        },
        Row {
            name: "snapshot with version.value",
            yaml: "segments:\n  - {name: s, connection: v, mode: snapshot, version: {value: '1'}}\n",
        },
        Row {
            name: "lookup with version.key",
            yaml: "segments:\n  - {name: s, connection: v, mode: lookup, version: {key: ver}}\n",
        },
        Row {
            name: "lookup with no cache",
            yaml: "segments:\n  - {name: s, connection: v, mode: lookup, lru: {enabled: false}}\n",
        },
    ];
    for row in rows {
        let store = Arc::new(MemoryStore::new());
        store.put_set(SET, &["alice"]);
        store.put_meta(META, announced(1));
        let (segments, _) = rig(row.yaml, &store);
        pass(&segments).await;
        assert_eq!(store.meta_calls(), 0, "{}", row.name);
        assert_eq!(segments.meta_of("s"), None, "{}", row.name);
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
            watch_pass(
                segments,
                &connection,
                semaffore_core::segments::Due::ALL,
                None,
            )
            .await,
        );
    }
    unread.saturating_add(segments.refresh().await)
}
