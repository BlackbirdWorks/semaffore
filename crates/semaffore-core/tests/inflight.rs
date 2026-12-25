//! A version change wins over a lookup that was already in flight (semaphore `resolver/version.go`
//! `setVersionLocked` starts a new generation, and a late answer of the old one writes nothing): the evaluation that
//! asked gets its answer, nobody after it gets that answer from the cache or from a held set.

use semaffore_testhelpers::refresh_held;
use semaffore_testhelpers::watch_pass;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use semaffore_core::segments::{
    Bindings, Command, MetaRead, Reply, SdkMeta, SegmentSetup, Segments, Store, StoreError,
};
use semaffore_core::source::BoxFuture;
use semaffore_core::trace::Trace;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::{ManualTicker, MemoryStore};
use tokio::sync::Notify;

const SET: &str = "semaphore:segment:{s}";
const META: &str = "semaphore:segment:{s}:meta";
const LOOKUP: &str = "segments:\n  - {name: s, connection: v, mode: lookup, lru: {hold: false}}\n";
const HELD: &str = "segments:\n  - {name: s, connection: v, mode: lookup}\n";

/// A store whose next set read or lookup answers with what the set held when it was asked, and then waits to be let
/// go: the evaluation is in flight while the test changes the set and announces a new version.
struct Gated {
    inner: Arc<MemoryStore>,
    armed: AtomicBool,
    entered: Notify,
    release: Notify,
    calls: AtomicUsize,
}

impl Gated {
    async fn hold(&self) {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}

impl Store for Gated {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let answer = self.inner.round_trip(commands).await;
            self.hold().await;
            answer
        })
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(async move {
            let answer = self.inner.members(key).await;
            self.hold().await;
            answer
        })
    }

    fn size<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        self.inner.size(key)
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        self.inner.metadata(keys)
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        self.inner.version(key)
    }
}

fn announced(version: i64) -> MetaRead {
    MetaRead::Found(SdkMeta {
        version: Some(version),
        updated_at: Some("2026-12-20T10:00:00Z".to_owned()),
        members: Some(1),
        pending: false,
        writer: semaffore_core::segments::WriterHints::default(),
    })
}

#[cfg(test)]
fn rig(yaml: &str) -> (Arc<Segments>, Arc<MemoryStore>, Arc<Gated>) {
    rig_on(yaml, &Arc::new(ManualTicker::default()))
}

#[cfg(test)]
fn rig_on(yaml: &str, clock: &Arc<ManualTicker>) -> (Arc<Segments>, Arc<MemoryStore>, Arc<Gated>) {
    let inner = Arc::new(MemoryStore::new());
    inner.put_set(SET, &["alice"]);
    inner.put_meta(META, announced(1));
    let gated = Arc::new(Gated {
        inner: Arc::clone(&inner),
        armed: AtomicBool::new(false),
        entered: Notify::new(),
        release: Notify::new(),
        calls: AtomicUsize::new(0),
    });
    let shared: Arc<dyn Store> = Arc::<Gated>::clone(&gated);
    let setup = SegmentSetup {
        states: semaffore_core::segments::ConnStates::default(),
        call: semaffore_core::segments::CallBound::default(),
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let doc = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
        .unwrap();
    (Arc::new(setup.build(&doc.segments)), inner, gated)
}

async fn ask(segments: &Segments, id: &str) -> SegmentState {
    let got = segments.prefetch_traced(&[("s", id)], &Trace::off()).await;
    semaffore_rules::SegmentLookup::state(
        &got,
        "s",
        Some(&serde_json::Value::String(id.to_owned())),
    )
}

#[tokio::test]
async fn an_answer_in_flight_across_a_version_change_is_never_cached() {
    let (segments, store, gated) = rig(LOOKUP);
    assert_eq!(pass(&segments).await, 0);
    gated.armed.store(true, Ordering::SeqCst);
    let asking = {
        let segments = Arc::clone(&segments);
        tokio::spawn(async move { ask(&segments, "bob").await })
    };
    gated.entered.notified().await;
    // the writer adds bob and announces version 2 while the lookup is on its way
    store.put_set(SET, &["alice", "bob"]);
    store.put_meta(META, announced(2));
    assert_eq!(pass(&segments).await, 0);
    gated.release.notify_one();
    // the evaluation that asked before the change gets what the store said then
    assert_eq!(asking.await.unwrap(), NotMember);
    // the next one asks the store again and sees the change
    assert_eq!(ask(&segments, "bob").await, Member);
}

#[tokio::test]
async fn a_held_set_read_across_a_version_change_is_not_kept() {
    let (segments, store, gated) = rig(HELD);
    assert_eq!(pass(&segments).await, 0);
    gated.armed.store(true, Ordering::SeqCst);
    let holding = {
        let segments = Arc::clone(&segments);
        tokio::spawn(async move { refresh_held(&segments, None).await })
    };
    gated.entered.notified().await;
    store.put_set(SET, &["alice", "bob"]);
    store.put_meta(META, announced(2));
    assert_eq!(pass(&segments).await, 0);
    gated.release.notify_one();
    assert_eq!(holding.await.unwrap(), 0);
    // the old set was dropped, not held: bob is looked up and found, and the holder reads again at once
    assert_eq!(ask(&segments, "bob").await, Member);
    let reads = store.set_reads();
    assert_eq!(refresh_held(&segments, None).await, 0);
    assert_eq!(
        store.set_reads(),
        reads.saturating_add(1),
        "read again at once"
    );
}

/// A held set that is installed starts a new generation, as semaphore `RefreshHeld` does: an answer that was asked
/// before it is neither cached nor joined, so it cannot come back when the set stops being held.
#[tokio::test]
async fn an_answer_older_than_a_held_set_does_not_come_back() {
    struct Case {
        name: &'static str,
        /// The old call ends before the set stops being held; else a later lookup finds it still on its way.
        ends_first: bool,
    }
    for case in [
        Case {
            name: "the late answer is not cached",
            ends_first: true,
        },
        Case {
            name: "the old call is not joined",
            ends_first: false,
        },
    ] {
        let clock = Arc::new(ManualTicker::default());
        let (segments, store, gated) = rig_on(
            "segments:\n  - {name: s, connection: v, mode: lookup, lru: {maxEntries: 3}}\n",
            &clock,
        );
        let spawn = || {
            let segments = Arc::clone(&segments);
            tokio::spawn(async move { ask(&segments, "alice").await })
        };
        gated.armed.store(true, Ordering::SeqCst);
        let early = spawn();
        gated.entered.notified().await;
        store.put_set(SET, &["bob"]);
        assert_eq!(refresh_held(&segments, None).await, 0, "{}", case.name);
        let held = ask(&segments, "alice").await;
        let (ended, running) = if case.ends_first {
            gated.release.notify_one();
            (Some(early.await.unwrap()), None)
        } else {
            (None, Some(early))
        };
        // over the limit: the set is not held any more
        store.put_set(SET, &["bob", "carol", "dave", "erin"]);
        clock.advance(Duration::from_secs(5));
        assert_eq!(refresh_held(&segments, None).await, 0, "{}", case.name);
        let later = spawn();
        let first = match running {
            Some(early) => {
                // the runtime has one thread: the yield lets the later lookup ask or join
                tokio::task::yield_now().await;
                gated.release.notify_one();
                Some(early.await.unwrap())
            }
            None => ended,
        };
        assert_eq!(
            (first, held, later.await.unwrap()),
            (Some(Member), NotMember, NotMember),
            "{}",
            case.name
        );
    }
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

/// Go (`segmentruntime.CheckDynamic`) does not serve a definition whose connection is not there: not a member, whatever
/// its `onError` says.
#[tokio::test]
async fn a_definition_of_an_undefined_connection_is_not_served() {
    let yaml = "segments: [{name: s, connection: nope, mode: lookup, onError: member}]";
    let (segments, _, _) = rig(yaml);
    assert_eq!(ask(&segments, "bob").await, NotMember);
}

/// An evaluation whose leader went away asks again as of now: it joins the call that started after the version change
/// and does not take its place with a third one.
#[tokio::test]
async fn a_retry_after_a_version_change_joins_the_newer_call() {
    let (segments, store, gated) = rig(LOOKUP);
    assert_eq!(pass(&segments).await, 0);
    let spawn = || {
        let segments = Arc::clone(&segments);
        tokio::spawn(async move { ask(&segments, "bob").await })
    };
    gated.armed.store(true, Ordering::SeqCst);
    let leader = spawn();
    gated.entered.notified().await;
    let waiter = spawn();
    // the runtime has one thread: the yield lets the waiter join the call and park
    tokio::task::yield_now().await;
    store.put_set(SET, &["alice", "bob"]);
    store.put_meta(META, announced(2));
    assert_eq!(pass(&segments).await, 0);
    gated.armed.store(true, Ordering::SeqCst);
    let newer = spawn();
    gated.entered.notified().await;
    leader.abort();
    assert!(leader.await.is_err_and(|ended| ended.is_cancelled()));
    tokio::task::yield_now().await;
    gated.release.notify_one();
    assert_eq!(
        (newer.await.unwrap(), waiter.await.unwrap()),
        (Member, Member)
    );
    assert_eq!(gated.calls.load(Ordering::SeqCst), 2);
}

/// The entries of a cache are told as they are now: one for each distinct id, never more than `maxEntries`, none after
/// a new generation.
#[tokio::test]
async fn the_entries_of_a_cache_are_counted() {
    let (segments, store, _gated) = rig(
        "segments:\n  - {name: s, connection: v, mode: lookup, lru: {hold: false, maxEntries: 2, shards: 1}}\n",
    );
    assert_eq!(pass(&segments).await, 0);
    let counted = || {
        let mut bindings = Bindings::default();
        bindings.add(&segments);
        let listed: Vec<usize> = bindings.lookups().iter().map(|seg| seg.entries).collect();
        (segments.stats().entries, listed)
    };
    let mut got = vec![counted()];
    for id in ["alice", "alice", "bob", "carol"] {
        ask(&segments, id).await;
        got.push(counted());
    }
    store.put_meta(META, announced(2));
    assert_eq!(pass(&segments).await, 0);
    got.push(counted());
    let want: Vec<(u64, Vec<usize>)> = [0, 1, 1, 2, 2, 0]
        .into_iter()
        .map(|n: u8| (u64::from(n), vec![usize::from(n)]))
        .collect();
    assert_eq!(got, want);
}
