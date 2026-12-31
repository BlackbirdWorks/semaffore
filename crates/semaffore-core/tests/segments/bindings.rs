//! `Bindings`, `connection_counts` and what `ConnectionCounts` tells: what the flag sets share, counted once.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{
    Bindings, BreakerTuning, CallBound, FileId, HeldSets, LookupEntries, SegmentSetup, Segments,
    Store, Trace,
};
use semaffore_testhelpers::{ManualTicker, MemoryStore};

use crate::snapshot;

/// Static `s`, lookup `l` on `v` and snapshot `n` on `v`, over a store that holds `alice` and is down or not. The
/// breaker opens at the first failure.
fn segments(down: bool) -> Segments {
    let store = Arc::new(MemoryStore::new());
    store.put_set("set", &["alice"]);
    store.set_down(down);
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    let breaker = BreakerTuning::new(Some(1), Some(Duration::from_secs(60)));
    segments.set_call_bound(CallBound::default().with_breaker(Some(breaker)));
    segments.add_static("s", ["alice".to_owned()]);
    segments.add_store("v", store);
    segments.add_lookup("l", semaffore_testhelpers::lookup_spec("set".to_owned()));
    segments.add_snapshot("n", snapshot("v"));
    segments
}

/// The segments after one refresh and one lookup of `alice`.
async fn used(down: bool) -> Arc<Segments> {
    let segments = segments(down);
    segments.refresh().await;
    segments
        .prefetch_traced(&[("l", "alice")], &Trace::off())
        .await;
    Arc::new(segments)
}

fn bound(sets: &[&Segments]) -> Bindings {
    let mut bindings = Bindings::default();
    for segments in sets {
        bindings.add(segments);
    }
    bindings
}

// `times`: how often the segments of one flag set are added.
#[rstest]
#[case::none(0, (0, 0, 0))]
#[case::once(1, (1, 1, 1))]
#[case::the_same_twice(2, (1, 1, 1))]
#[tokio::test]
async fn add(#[case] times: usize, #[case] want: (usize, usize, usize)) {
    let segments = used(false).await;
    let bindings = bound(&vec![segments.as_ref(); times]);
    assert_eq!(
        (
            bindings.lookups().len(),
            bindings.snapshots().len(),
            bindings.held_members()
        ),
        want
    );
}

#[rstest]
#[case::none(0, 0)]
#[case::one_set(1, 1)]
#[case::the_same_set_twice(2, 1)]
fn static_members(#[case] times: usize, #[case] want: usize) {
    let segments = segments(false);
    assert_eq!(Bindings::static_members(vec![&segments; times]), want);
}

#[rstest]
#[case::loaded(false, 1)]
#[case::never_loaded(true, 0)]
#[tokio::test]
async fn held_members(#[case] down: bool, #[case] want: usize) {
    assert_eq!(bound(&[used(down).await.as_ref()]).held_members(), want);
}

// `on`: whether the breaker is on.
#[rstest]
#[case::with_a_breaker(true)]
#[case::without(false)]
#[tokio::test]
async fn lookups(#[case] on: bool) {
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    let breaker = BreakerTuning::new(Some(1), Some(Duration::from_secs(60)));
    let breaker = on.then_some(breaker);
    segments.set_call_bound(CallBound::default().with_breaker(breaker));
    segments.add_store("v", Arc::new(MemoryStore::new()));
    segments.add_lookup("l", semaffore_testhelpers::lookup_spec("set".to_owned()));
    segments
        .prefetch_traced(&[("l", "alice")], &Trace::off())
        .await;
    let want = LookupEntries {
        connection: "v".to_owned(),
        name: "l".to_owned(),
        entries: 1,
        breaker,
    };
    assert_eq!(bound(&[&segments]).lookups(), [want]);
}

// A binding is of a file and a connection. `flag_sets`: how many list the one file.
#[rstest]
#[case::nothing(0, 0)]
#[case::one_flag_set(1, 1)]
#[case::two_that_share_the_file(2, 1)]
fn live(#[case] flag_sets: usize, #[case] want: usize) {
    let body = semaffore_testhelpers::segments_file(
        "segments:\n  - {name: n, connection: v, mode: lookup}\n",
    );
    let document = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let setup = SegmentSetup {
        stores: BTreeMap::from([("v".to_owned(), store)]),
        ..semaffore_testhelpers::segment_setup()
    };
    let files = [(
        FileId::new("v", "a.yaml", body.as_bytes()),
        Arc::clone(&document),
    )];
    let sets: Vec<Segments> = (0..flag_sets)
        .map(|_| {
            setup
                .build(&document.segments)
                .checked_by_object(&setup, &files)
        })
        .collect();
    assert_eq!(bound(&sets.iter().collect::<Vec<_>>()).live(), want);
}

// A segment made by hand has no file, so no binding.
#[rstest]
fn live_of_segments_made_by_hand() {
    assert_eq!(bound(&[&segments(false)]).live(), 0);
}

#[rstest]
#[case::loaded(false, HeldSets { loaded: 1, members: 1, ..HeldSets::default() })]
#[case::never_loaded(true, HeldSets { never_loaded: 1, ..HeldSets::default() })]
#[tokio::test]
async fn snapshots(#[case] down: bool, #[case] want: HeldSets) {
    let bindings = bound(&[used(down).await.as_ref()]);
    assert_eq!(bindings.snapshots().get("v"), Some(&want));
}

// `want`: lookups, store errors, closed and open breakers. The failed pull of the snapshot is a store error too.
#[rstest]
#[case::the_store_answers(false, (1, 0, 1, 0))]
#[case::the_store_is_down(true, (1, 2, 0, 1))]
#[tokio::test]
async fn connection_counts(#[case] down: bool, #[case] want: (u64, u64, u64, u64)) {
    let segments = used(down).await;
    let counts = semaffore_core::connection_counts([&segments, &segments])["v"];
    assert_eq!(
        (
            counts.lookups,
            counts.store_errors,
            counts.closed,
            counts.open
        ),
        want
    );
}

#[rstest]
#[case::the_store_answers(false, [0, 0, 0])]
#[case::the_breaker_opens(true, [0, 1, 0])]
#[tokio::test]
async fn transitions(#[case] down: bool, #[case] want: [u64; 3]) {
    let counts = semaffore_core::connection_counts([&used(down).await])["v"];
    let states = ["closed", "open", "half_open"];
    assert_eq!(
        counts.transitions().collect::<Vec<_>>(),
        states.into_iter().zip(want).collect::<Vec<_>>()
    );
}

// The reasons in their order; a failed lookup is counted under `store`.
#[rstest]
#[case::the_store_answers(false, 0)]
#[case::the_store_is_down(true, 1)]
#[tokio::test]
async fn unknown(#[case] down: bool, #[case] store: u64) {
    let counts = semaffore_core::connection_counts([&used(down).await])["v"];
    assert_eq!(
        counts.unknown().collect::<Vec<_>>(),
        [
            ("store", store),
            ("circuit_open", 0),
            ("timeout", 0),
            ("unsupported_format", 0),
            ("unanswered", 0)
        ]
    );
}

// `ids`: the ids whose answers the one cache of the lookup segment holds.
#[rstest]
#[case::one_answer(&["alice"], 1)]
#[case::two_answers(&["alice", "bob"], 2)]
#[tokio::test]
async fn cache_entries(#[case] ids: &[&str], #[case] want: usize) {
    let segments = segments(false);
    for id in ids {
        segments.prefetch_traced(&[("l", *id)], &Trace::off()).await;
    }
    let entries = Bindings::cache_entries([&segments, &segments]);
    assert_eq!(entries.get("v"), Some(&want));
}

// `flag_sets`: each with its own loaded set of the snapshot segment.
#[rstest]
#[case::one_loaded_set(1)]
#[case::two_loaded_sets(2)]
#[tokio::test]
async fn snapshot_sets(#[case] flag_sets: usize) {
    let mut all = Vec::new();
    for _ in 0..flag_sets {
        all.push(used(false).await);
    }
    let sets: Vec<&Segments> = all.iter().map(Arc::as_ref).collect();
    assert_eq!(Bindings::snapshot_sets(sets), flag_sets);
}
