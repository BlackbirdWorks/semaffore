//! A version change wins over a lookup that was already in flight (semaphore `resolver/version.go`
//! `setVersionLocked` starts a new generation, and a late answer of the old one writes nothing): the evaluation that
//! asked gets its answer, nobody after it gets that answer from the cache or from a held set.

use semaffore_testhelpers::announced;
use semaffore_testhelpers::refresh_held;
use semaffore_testhelpers::segment_stats;
use semaffore_testhelpers::watch_pass;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{Bindings, SegmentSetup, Segments, Store, Trace};
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::{ManualTicker, ScriptedStore, StoreCall};

const SET: &str = "semaphore:segment:{s}";
const META: &str = "semaphore:segment:{s}:meta";
const LOOKUP: &str = "segments:\n  - {name: s, connection: v, mode: lookup, lru: {hold: false}}\n";
const HELD: &str = "segments:\n  - {name: s, connection: v, mode: lookup}\n";

#[cfg(test)]
fn rig(yaml: &str) -> (Arc<Segments>, Arc<ScriptedStore>) {
    rig_on(yaml, &Arc::new(ManualTicker::default()))
}

#[cfg(test)]
fn rig_on(yaml: &str, clock: &Arc<ManualTicker>) -> (Arc<Segments>, Arc<ScriptedStore>) {
    let store = Arc::new(ScriptedStore::new());
    store.data().put_set(SET, &["alice"]);
    store.data().put_meta(META, announced(1));
    let shared: Arc<dyn Store> = Arc::<ScriptedStore>::clone(&store);
    let setup = SegmentSetup {
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        clock: Arc::<ManualTicker>::clone(clock),
        ..semaffore_testhelpers::segment_setup()
    };
    let doc = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
        .unwrap();
    (Arc::new(setup.build(&doc.segments)), store)
}

async fn ask(segments: &Segments, id: &str) -> SegmentState {
    let got = segments.prefetch_traced(&[("s", id)], &Trace::off()).await;
    semaffore_rules::SegmentLookup::state(
        &got,
        "s",
        Some(&serde_json::Value::String(id.to_owned())),
    )
}

#[rstest]
#[tokio::test]
async fn an_answer_in_flight_across_a_version_change_is_never_cached() {
    let (segments, store) = rig(LOOKUP);
    assert_eq!(pass(&segments).await, 0);
    let hold = store.hold_next_answer(StoreCall::RoundTrip);
    let asking = {
        let segments = Arc::clone(&segments);
        tokio::spawn(async move { ask(&segments, "bob").await })
    };
    assert!(hold.arrived(1).await);
    // the writer adds bob and announces version 2 while the lookup is on its way
    store.data().put_set(SET, &["alice", "bob"]);
    store.data().put_meta(META, announced(2));
    assert_eq!(pass(&segments).await, 0);
    hold.release(1);
    // the evaluation that asked before the change gets what the store said then
    assert_eq!(asking.await.unwrap(), NotMember);
    // the next one asks the store again and sees the change
    assert_eq!(ask(&segments, "bob").await, Member);
}

#[rstest]
#[tokio::test]
async fn a_held_set_read_across_a_version_change_is_not_kept() {
    let (segments, store) = rig(HELD);
    assert_eq!(pass(&segments).await, 0);
    let hold = store.hold_next_answer(StoreCall::Members);
    let holding = {
        let segments = Arc::clone(&segments);
        tokio::spawn(async move { refresh_held(&segments, None).await })
    };
    assert!(hold.arrived(1).await);
    store.data().put_set(SET, &["alice", "bob"]);
    store.data().put_meta(META, announced(2));
    assert_eq!(pass(&segments).await, 0);
    hold.release(1);
    assert_eq!(holding.await.unwrap(), 0);
    // the old set was dropped, not held: bob is looked up and found, and the holder reads again at once
    assert_eq!(ask(&segments, "bob").await, Member);
    let reads = store.data().set_reads();
    assert_eq!(refresh_held(&segments, None).await, 0);
    assert_eq!(
        store.data().set_reads(),
        reads.saturating_add(1),
        "read again at once"
    );
}

/// A held set that is installed starts a new generation, as semaphore `RefreshHeld` does: an answer that was asked
/// before it is neither cached nor joined, so it cannot come back when the set stops being held.
// `ends_first`: The old call ends before the set stops being held; else a later lookup finds it still on its way.
#[rstest]
#[case::the_late_answer_is_not_cached(true)]
#[case::the_old_call_is_not_joined(false)]
#[tokio::test]
async fn an_answer_older_than_a_held_set_does_not_come_back(#[case] ends_first: bool) {
    let clock = Arc::new(ManualTicker::default());
    let (segments, store) = rig_on(
        "segments:\n  - {name: s, connection: v, mode: lookup, lru: {maxEntries: 3}}\n",
        &clock,
    );
    let spawn = || {
        let segments = Arc::clone(&segments);
        tokio::spawn(async move { ask(&segments, "alice").await })
    };
    let hold = store.hold_next_answer(StoreCall::RoundTrip);
    let early = spawn();
    assert!(hold.arrived(1).await);
    store.data().put_set(SET, &["bob"]);
    assert_eq!(refresh_held(&segments, None).await, 0);
    let held = ask(&segments, "alice").await;
    let (ended, running) = if ends_first {
        hold.release(1);
        (Some(early.await.unwrap()), None)
    } else {
        (None, Some(early))
    };
    // over the limit: the set is not held any more
    store.data().put_set(SET, &["bob", "carol", "dave", "erin"]);
    clock.advance(Duration::from_secs(5));
    assert_eq!(refresh_held(&segments, None).await, 0);
    let later = spawn();
    let first = match running {
        Some(early) => {
            // the runtime has one thread: the yield lets the later lookup ask or join
            tokio::task::yield_now().await;
            hold.release(1);
            Some(early.await.unwrap())
        }
        None => ended,
    };
    assert_eq!(
        (first, held, later.await.unwrap()),
        (Some(Member), NotMember, NotMember)
    );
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

/// Go (`segmentruntime.CheckDynamic`) does not serve a definition whose connection is not there: not a member, whatever
/// its `onError` says.
#[rstest]
#[tokio::test]
async fn a_definition_of_an_undefined_connection_is_not_served() {
    let yaml = "segments: [{name: s, connection: nope, mode: lookup, onError: member}]";
    let (segments, _) = rig(yaml);
    assert_eq!(ask(&segments, "bob").await, NotMember);
}

/// The entries of a cache are told as they are now: one for each distinct id, never more than `maxEntries`, none after
/// a new generation.
#[rstest]
#[tokio::test]
async fn the_entries_of_a_cache_are_counted() {
    let (segments, store) = rig(
        "segments:\n  - {name: s, connection: v, mode: lookup, lru: {hold: false, maxEntries: 2, shards: 1}}\n",
    );
    assert_eq!(pass(&segments).await, 0);
    let counted = || {
        let mut bindings = Bindings::default();
        bindings.add(&segments);
        let listed: Vec<usize> = bindings.lookups().iter().map(|seg| seg.entries).collect();
        (segment_stats(&segments).entries, listed)
    };
    let mut got = vec![counted()];
    for id in ["alice", "alice", "bob", "carol"] {
        ask(&segments, id).await;
        got.push(counted());
    }
    store.data().put_meta(META, announced(2));
    assert_eq!(pass(&segments).await, 0);
    got.push(counted());
    let want: Vec<(u64, Vec<usize>)> = [0, 1, 1, 2, 2, 0]
        .into_iter()
        .map(|n: u8| (u64::from(n), vec![usize::from(n)]))
        .collect();
    assert_eq!(got, want);
}
