//! Segment membership against an in-memory store double: both layouts, the round trip count, the cache, onError,
//! missing keys and snapshots.

use semaffore_testhelpers::segment_stats;
use semaffore_testhelpers::watch_pass;
use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_config::{Layout, MissingKey, SegmentOnError};
use semaffore_core::{
    LookupSpec, Normalize, Segments, SnapshotSpec, SnapshotVersion, Trace, default_key,
};
use semaffore_rules::SegmentState::{self, Member, NotMember, Unknown};
use semaffore_rules::SegmentStatus;
use semaffore_testhelpers::{ManualTicker, ManualWaiter, MemoryStore, lookup_spec, wait_until};

fn spec(layout: Layout, name: &str, missing: MissingKey, on_error: SegmentOnError) -> LookupSpec {
    LookupSpec {
        layout,
        missing,
        on_error,
        shards: 16,
        ..lookup_spec(default_key("", name, layout))
    }
}

fn rig(store: &Arc<MemoryStore>) -> (Segments, Arc<ManualTicker>) {
    let clock = Arc::new(ManualTicker::default());
    let mut segments = Segments::new(Arc::<ManualTicker>::clone(&clock), 0);
    segments.add_store("v", Arc::<MemoryStore>::clone(store));
    (segments, clock)
}

async fn ask(segments: &Segments, name: &str, id: &str) -> SegmentState {
    let got = segments.prefetch_traced(&[(name, id)], &Trace::off()).await;
    semaffore_rules::SegmentLookup::state(
        &got,
        name,
        Some(&serde_json::Value::String(id.to_owned())),
    )
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let met = wait_until(Duration::from_millis(1), async || done()).await;
    assert!(met, "{what}");
}

fn populated() -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    store.put_set("semaphore:segment:{s}", &["alice"]);
    store.put_key("semaphore:segment:k:alice");
    store
}

#[rstest]
#[case::set_member(Layout::Set, "s", MissingKey::NotMember, "alice", Member)]
#[case::set_not_member(Layout::Set, "s", MissingKey::NotMember, "bob", NotMember)]
#[case::keys_member(Layout::Keys, "k", MissingKey::NotMember, "alice", Member)]
#[case::keys_not_member(Layout::Keys, "k", MissingKey::NotMember, "bob", NotMember)]
// the set key is absent: notMember answers NotMember, unknown answers Unknown then onError (here unknown)
#[case::absent_set_not_member(Layout::Set, "gone", MissingKey::NotMember, "alice", NotMember)]
#[case::absent_set_unknown(Layout::Set, "gone", MissingKey::Unknown, "alice", Unknown)]
// an existing set with missingKey unknown still answers NotMember for a non-member
#[case::existing_set_unknown_non_member(Layout::Set, "s", MissingKey::Unknown, "bob", NotMember)]
#[tokio::test]
async fn hit_miss_and_missing_key_for_both_layouts(
    #[case] layout: Layout,
    #[case] name: &str,
    #[case] missing: MissingKey,
    #[case] id: &str,
    #[case] want: SegmentState,
) {
    let store = populated();
    let (mut segments, _) = rig(&store);
    segments.add_lookup(name, spec(layout, name, missing, SegmentOnError::Unknown));
    assert_eq!((ask(&segments, name, id).await, store.calls()), (want, 1));
}

#[rstest]
#[case::unknown(SegmentOnError::Unknown, Unknown)]
#[case::not_member(SegmentOnError::NotMember, NotMember)]
#[case::member(SegmentOnError::Member, Member)]
#[tokio::test]
async fn store_error_follows_on_error(
    #[values(Layout::Set, Layout::Keys)] layout: Layout,
    #[case] on_error: SegmentOnError,
    #[case] want: SegmentState,
) {
    let store = populated();
    store.set_down(true);
    let (mut segments, _) = rig(&store);
    segments.add_lookup("s", spec(layout, "s", MissingKey::NotMember, on_error));
    assert_eq!(ask(&segments, "s", "alice").await, want);
    // a failure is not cached: the next evaluation asks again
    store.set_down(false);
    let again = ask(&segments, "s", "alice").await;
    assert_eq!(store.calls(), 2);
    assert_eq!(
        again,
        if layout == Layout::Set {
            Member
        } else {
            NotMember
        }
    );
}

#[rstest]
#[case::set(Layout::Set, "s")]
#[case::keys(Layout::Keys, "k")]
#[tokio::test]
async fn cache_ttl_capacity_and_zero_calls(#[case] layout: Layout, #[case] name: &str) {
    let store = populated();
    let (mut segments, clock) = rig(&store);
    let mut one = spec(layout, name, MissingKey::NotMember, SegmentOnError::Unknown);
    one.max_entries = 2;
    one.shards = 1; // one order over both entries
    segments.add_lookup(name, one);
    assert_eq!(ask(&segments, name, "alice").await, Member);
    assert_eq!(ask(&segments, name, "alice").await, Member); // hit: no call
    assert_eq!(store.calls(), 1);
    let view = segment_stats(&segments);
    assert_eq!(
        (view.lru_hits, view.lru_misses, view.round_trips),
        (1, 1, 1)
    );
    // a non-member lives for the negative ttl (5 s), a member for the ttl (30 s)
    assert_eq!(ask(&segments, name, "bob").await, NotMember);
    clock.advance(Duration::from_secs(6));
    assert_eq!(ask(&segments, name, "alice").await, Member);
    assert_eq!(store.calls(), 2); // bob expired and was asked again below, alice still cached
    assert_eq!(ask(&segments, name, "bob").await, NotMember);
    assert_eq!(store.calls(), 3);
    clock.advance(Duration::from_secs(31));
    assert_eq!(ask(&segments, name, "alice").await, Member);
    assert_eq!(store.calls(), 4);
    // capacity 2: a third id pushes the oldest out
    assert_eq!(ask(&segments, name, "bob").await, NotMember);
    assert_eq!(ask(&segments, name, "carol").await, NotMember);
    let before = store.calls();
    assert_eq!(ask(&segments, name, "alice").await, Member);
    assert_eq!(store.calls(), before.saturating_add(1));
}

#[rstest]
#[case::one(1)]
#[case::three(3)]
#[case::ten(10)]
#[tokio::test]
async fn one_round_trip_for_one_three_and_ten_segments_mixed_layouts(#[case] count: usize) {
    let store = Arc::new(MemoryStore::new());
    let (mut segments, _) = rig(&store);
    let mut wanted = Vec::new();
    for n in 0..count {
        let name = format!("seg-{n}");
        let layout = if n % 2 == 0 {
            Layout::Set
        } else {
            Layout::Keys
        };
        store.put_set(&default_key("", &name, Layout::Set), &["alice"]);
        store.put_key(&format!("{}alice", default_key("", &name, Layout::Keys)));
        segments.add_lookup(
            &name,
            spec(layout, &name, MissingKey::Unknown, SegmentOnError::Unknown),
        );
        wanted.push(name);
    }
    let pairs: Vec<(&str, &str)> = wanted.iter().map(|name| (name.as_str(), "alice")).collect();
    let got = segments.prefetch_traced(&pairs, &Trace::off()).await;
    for name in &wanted {
        let state =
            semaffore_rules::SegmentLookup::state(&got, name, Some(&serde_json::json!("alice")));
        assert_eq!(state, Member);
    }
    assert_eq!(store.calls(), 1);
    assert_eq!(segment_stats(&segments).round_trips, 1);
    // all hits now: no call
    let _ = segments.prefetch_traced(&pairs, &Trace::off()).await;
    assert_eq!(store.calls(), 1, "all hits");
}

#[rstest]
#[tokio::test]
async fn static_snapshot_normalisation_and_undefined() {
    let store = populated();
    let (mut segments, _) = rig(&store);
    segments.add_static("vip", ["alice".to_owned()]);
    assert_eq!(ask(&segments, "vip", "alice").await, Member);
    assert_eq!(ask(&segments, "vip", "bob").await, NotMember);
    assert_eq!(
        ask(&segments, "nobody-defined-this", "alice").await,
        NotMember
    );
    assert_eq!(store.calls(), 0);

    let mut norm = spec(
        Layout::Set,
        "s",
        MissingKey::NotMember,
        SegmentOnError::Unknown,
    );
    norm.normalize = Normalize::TrimLower;
    norm.key = "semaphore:segment:{s}".to_owned();
    segments.add_lookup("s", norm);
    assert_eq!(ask(&segments, "s", "  ALICE ").await, Member);
    // longer than the id limit: not a member, never sent
    let long = "x".repeat(600);
    let calls = store.calls();
    assert_eq!(ask(&segments, "s", &long).await, NotMember);
    assert_eq!(store.calls(), calls);

    segments.add_snapshot(
        "snap",
        SnapshotSpec {
            connection: "v".to_owned(),
            key: "semaphore:segment:{s}".to_owned(),
            missing: MissingKey::NotMember,
            on_error: SegmentOnError::Unknown,
            normalize: Normalize::None,
            version: SnapshotVersion::Key("ver".to_owned()),
            meta_key: None,
            interval: semaffore_core::DEFAULT_VERSION_INTERVAL,
        },
    );
    assert_eq!(ask(&segments, "snap", "alice").await, Unknown); // not loaded yet: onError
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(ask(&segments, "snap", "alice").await, Member);
    // same version: no reload; new members without a version bump are not seen
    store.put_set("semaphore:segment:{s}", &["alice", "dora"]);
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(segment_stats(&segments).snapshot_loads, 1);
    assert_eq!(ask(&segments, "snap", "dora").await, NotMember);
    // a version bump reloads
    store.put_version("ver", "2");
    assert_eq!(
        watch_pass(&segments, "v", semaffore_core::Due::ALL, None).await,
        0
    );
    assert_eq!(segment_stats(&segments).snapshot_loads, 2);
    assert_eq!(ask(&segments, "snap", "dora").await, Member);
    // the store goes down: last good set keeps answering
    store.set_down(true);
    store.put_version("ver", "3");
    assert_eq!(
        watch_pass(&segments, "v", semaffore_core::Due::ALL, None).await,
        1
    ); // the read fails: one segment unread, the set stays
    assert_eq!(ask(&segments, "snap", "dora").await, Member);
}

/// Two raw ids of one evaluation that normalise to one key: the second waits on the lookup that its own evaluation
/// started, so both are answered by one call and nothing waits on itself.
#[rstest]
#[tokio::test]
async fn two_raw_ids_of_one_evaluation_with_one_key_share_one_lookup() {
    let store = populated();
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 8);
    segments.add_store("v", Arc::<MemoryStore>::clone(&store));
    let mut norm = spec(
        Layout::Set,
        "s",
        MissingKey::NotMember,
        SegmentOnError::Unknown,
    );
    norm.normalize = Normalize::TrimLower;
    norm.key = "semaphore:segment:{s}".to_owned();
    segments.add_lookup("s", norm);
    let got = segments
        .prefetch_traced(&[("s", "Alice"), ("s", "alice")], &Trace::off())
        .await;
    let states = ["Alice", "alice"].map(|id| {
        semaffore_rules::SegmentLookup::state(
            &got,
            "s",
            Some(&serde_json::Value::String(id.to_owned())),
        )
    });
    assert_eq!((states, store.calls()), ([Member, Member], 1));
}

/// An id over the limit is answered as not a member without a call: it is neither a cache hit nor a miss, in the
/// counters and in the tally of the span (Go `normalized.oversized`, which counts it apart).
#[rstest]
#[tokio::test]
async fn an_id_over_the_limit_is_neither_a_hit_nor_a_miss() {
    let store = populated();
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 8);
    segments.add_store("v", Arc::<MemoryStore>::clone(&store));
    segments.add_lookup(
        "s",
        spec(
            Layout::Set,
            "s",
            MissingKey::NotMember,
            SegmentOnError::Unknown,
        ),
    );
    let got = segments
        .prefetch_traced(&[("s", "far-too-long-an-id")], &Trace::off())
        .await;
    let tally = got.tally();
    assert_eq!(
        (tally.hits, tally.misses, tally.store_calls),
        (0, 0, 0),
        "the tally"
    );
    let stats = segment_stats(&segments);
    assert_eq!(
        (stats.lru_hits, stats.lru_misses, stats.round_trips),
        (0, 0, 0),
        "the counters"
    );
    assert_eq!(
        semaffore_rules::SegmentLookup::state(
            &got,
            "s",
            Some(&serde_json::Value::String("far-too-long-an-id".to_owned()))
        ),
        NotMember
    );
}

/// A call in which any command is answered with an error is a failed call in the tally (semaphore `LookupError` with
/// `Failed > 0`: the span says `failed`), also when other commands of it were answered.
#[rstest]
#[case::all_answered(None, false, false, [Member, Member])]
#[case::one_segment_answers_an_error(Some("semaphore:segment:{t}"), false, true, [Member, Unknown])]
#[case::the_store_is_down(None, true, true, [Unknown, Unknown])]
#[tokio::test]
async fn a_partial_failure_is_a_failed_call_in_the_tally(
    #[case] refuse: Option<&str>,
    #[case] down: bool,
    #[case] want_failed: bool,
    #[case] want: [SegmentState; 2],
) {
    let store = Arc::new(MemoryStore::new());
    store.put_set("semaphore:segment:{s}", &["alice"]);
    store.put_set("semaphore:segment:{t}", &["alice"]);
    if let Some(key) = refuse {
        store.refuse_key(key);
    }
    store.set_down(down);
    let (mut segments, _) = rig(&store);
    for name in ["s", "t"] {
        segments.add_lookup(
            name,
            spec(
                Layout::Set,
                name,
                MissingKey::NotMember,
                SegmentOnError::Unknown,
            ),
        );
    }
    let got = segments
        .prefetch_traced(&[("s", "alice"), ("t", "alice")], &Trace::off())
        .await;
    let subject = serde_json::Value::String("alice".to_owned());
    let have = [
        semaffore_rules::SegmentLookup::state(&got, "s", Some(&subject)),
        semaffore_rules::SegmentLookup::state(&got, "t", Some(&subject)),
    ];
    assert_eq!((have, got.tally().failed), (want, want_failed));
}

// semaphore `settle` and `deliver`: a lookup of a missing set is a healthy "unknown" only while the call succeeded; a
// call that failed in another command leaves it failed like any lookup without an answer.
#[rstest]
#[case::the_call_succeeds(None, false)]
#[case::another_command_fails(Some("t"), true)]
#[tokio::test]
async fn a_missing_set_is_a_failed_answer_only_when_its_call_failed(
    #[case] refused: Option<&str>,
    #[case] want_failed: bool,
) {
    let store = populated();
    if let Some(segment) = refused {
        store.refuse_key(&default_key("", segment, Layout::Set));
    }
    let (mut segments, _) = rig(&store);
    for segment in ["gone", "t"] {
        segments.add_lookup(
            segment,
            spec(
                Layout::Set,
                segment,
                MissingKey::Unknown,
                SegmentOnError::Unknown,
            ),
        );
    }
    let got = segments
        .prefetch_traced(&[("gone", "alice"), ("t", "alice")], &Trace::off())
        .await;
    let subject = serde_json::Value::String("alice".to_owned());
    assert_eq!(
        semaffore_rules::SegmentLookup::answer(&got, "gone", Some(&subject)).status
            == SegmentStatus::StoreError,
        want_failed
    );
}

/// A snapshot read that does not end is given up after the minute of the whole refresh (semaphore
/// `DefaultPullTimeout`): the read fails and the last complete set stays. The bound is waited on the injected waiter.
#[rstest]
#[tokio::test]
async fn a_snapshot_read_that_never_ends_fails_at_the_refresh_bound() {
    let store = populated();
    let (mut segments, _) = rig(&store);
    let waiter = Arc::new(ManualWaiter::new());
    segments.set_waiter(Arc::<ManualWaiter>::clone(&waiter));
    segments.add_snapshot(
        "snap",
        SnapshotSpec {
            connection: "v".to_owned(),
            key: "semaphore:segment:{s}".to_owned(),
            missing: MissingKey::NotMember,
            on_error: SegmentOnError::Unknown,
            normalize: Normalize::None,
            version: SnapshotVersion::Key("ver".to_owned()),
            meta_key: None,
            interval: semaffore_core::DEFAULT_VERSION_INTERVAL,
        },
    );
    store.put_version("ver", "1");
    assert_eq!(segments.refresh().await, 0);
    store.put_set("semaphore:segment:{s}", &["bob"]);
    store.put_version("ver", "2");
    store.hang();
    let before = waiter.waits();
    let pass = watch_pass(&segments, "v", semaffore_core::Due::ALL, None);
    let (unread, ()) = tokio::join!(pass, async {
        until("the read is bounded", || waiter.waits() > before).await;
        waiter.tick();
    });
    assert_eq!(
        (
            unread,
            waiter.delays().last().copied(),
            ask(&segments, "snap", "alice").await
        ),
        (1, Some(Duration::from_secs(60)), Member)
    );
}
