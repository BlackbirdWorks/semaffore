//! The watcher of a connection (semaphore `segmentruntime` `RunVersions`, `segBinding.poll`, `Holder.Refresh`,
//! `Resolver.RefreshVersions`): a constant tick of 100 ms, one binding for each flag set's segments with absolute due
//! times that a reload does not move, the snapshot segments refreshed (pulled when their version changed, in full when
//! they have none) and the lookup versions read when their own due time has come, one call for each binding and tick.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use semaffore_core::poll::{MetaWatch, run_meta_watch};
use semaffore_core::segments::{ConnStates, MetaRead, SdkMeta, SegmentSetup, Segments, Store};
use semaffore_core::state::{Registry, SegmentsHandle, Snapshot};
use semaffore_core::trace::Trace;
use semaffore_eval::Queries;
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_rules::SegmentStatus;
use semaffore_testhelpers::{ManualTicker, ManualWaiter, MemoryStore, Passes, capture_logs};
use tokio::sync::watch;

const SET: &str = "semaphore:segment:{s}";
const SNAPSHOT: &str =
    "segments:\n  - {name: s, connection: a, mode: snapshot, version: {key: ver, interval: 1s}}\n";
const LOOKUP: &str = "segments:\n  - {name: s, connection: a, mode: lookup, lru: {hold: false}, version: {key: ver, interval: 1s}}\n";
const LOOKUP_SLOW: &str = "segments:\n  - {name: s, connection: a, mode: lookup, lru: {hold: false}, version: {key: ver, interval: 2s}}\n";
const NONE: &str = "segments:\n  - {name: s, connection: a, mode: snapshot}\n";
const FIXED: &str =
    "segments:\n  - {name: s, connection: a, mode: snapshot, version: {value: x}}\n";
const FAST: &str = "segments:\n  - {name: f, connection: a, mode: lookup, lru: {hold: false}, version: {key: kf, interval: 1s}}\n";
const SLOW: &str = "segments:\n  - {name: w, connection: a, mode: lookup, lru: {hold: false}, version: {key: kw, interval: 10s}}\n";
const MIXED: &str = "segments:\n  - {name: fast, connection: a, mode: snapshot, version: {key: fast-ver, interval: 1s}}\n  - {name: slow, connection: a, mode: lookup, version: {key: slow-ver, interval: 10s}}\n";

fn setup(store: &Arc<MemoryStore>) -> SegmentSetup {
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(store);
    SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::segments::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    }
}

/// Publish one flag set that uses the segments of `yaml`; the first read is the one the loader makes at build.
async fn publish(registry: &Registry, setup: &SegmentSetup, yaml: &str) -> Arc<Segments> {
    let doc = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
        .unwrap();
    let built = setup.build(&doc.segments);
    built.follow_meta().await;
    let handle = SegmentsHandle(Arc::new(built));
    let set = semaffore_testhelpers::flag_set(
        "set".to_owned(),
        Vec::new(),
        (BTreeMap::new(), Queries::default()),
        "v".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
    .with_segments(BTreeMap::new(), Some(handle.clone()));
    registry.store(Snapshot::new(vec![set]));
    handle.0
}

/// Publish the same segments again in a new snapshot, as a pass does that found a change of another flag set.
fn republish(registry: &Registry, segments: &Arc<Segments>) {
    let set = semaffore_testhelpers::flag_set(
        "set".to_owned(),
        Vec::new(),
        (BTreeMap::new(), Queries::default()),
        "v".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
    .with_segments(BTreeMap::new(), Some(SegmentsHandle(Arc::clone(segments))));
    registry.store(Snapshot::new(vec![set]));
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

/// How many times the watcher read the version key.
fn reads_of(store: &MemoryStore, key: &str) -> usize {
    store
        .watched()
        .iter()
        .flat_map(|(versions, _)| versions)
        .filter(|read| read.as_str() == key)
        .count()
}

async fn ask(segments: &Segments, name: &str, id: &str) -> SegmentState {
    let got = segments.prefetch_traced(&[(name, id)], &Trace::off()).await;
    got.state(name, Some(&serde_json::Value::String(id.to_owned())))
}

async fn settled(waiter: &ManualWaiter, waits: u64) {
    while waiter.waits() < waits {
        tokio::task::yield_now().await;
    }
}

struct Run {
    waiter: Arc<ManualWaiter>,
    passes: Arc<Passes>,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl Run {
    async fn start(registry: &Arc<Registry>) -> Self {
        let waiter = Arc::new(ManualWaiter::new());
        let passes = Arc::new(Passes::default());
        let (stop, stopped) = watch::channel(false);
        let task = {
            let (registry, waiter, hook) =
                (Arc::clone(registry), Arc::clone(&waiter), passes.hook());
            tokio::spawn(async move {
                run_meta_watch(
                    MetaWatch {
                        connection: "a".to_owned(),
                        registry,
                        on_pass: hook,
                        tracer: None,
                    },
                    waiter.as_ref(),
                    |_| Duration::ZERO,
                    stopped,
                )
                .await;
            })
        };
        settled(&waiter, 1).await;
        let run = Self {
            waiter,
            passes,
            stop,
            task,
        };
        // the first tick arms the binding, with no spread: its first poll is due at once (`snapNext` and `lookupNext`
        // start at 0), the next ones an interval later
        run.advance(1).await;
        run
    }

    /// `ticks` ticks of the watcher (100 ms each): each one ends the wait and waits until the watcher waits again.
    async fn advance(&self, ticks: u64) {
        for _ in 0..ticks {
            let next = self.waiter.waits().saturating_add(1);
            self.waiter.tick();
            settled(&self.waiter, next).await;
            self.passes.idle().await;
        }
    }

    async fn end(self) {
        let _ = self.stop.send(true);
        self.task.await.unwrap();
    }
}

#[tokio::test]
async fn a_declared_snapshot_version_is_followed_with_no_flag_pass() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_version("ver", "1");
    let registry = Arc::new(Registry::new());
    let segments = publish(&registry, &setup(&store), SNAPSHOT).await;
    assert_eq!(segments.refresh().await, 0, "the first load");
    assert_eq!(segments.stats().snapshot_loads, 1);
    let run = Run::start(&registry).await;
    assert!(
        run.waiter
            .delays()
            .iter()
            .all(|d| *d == Duration::from_millis(100)),
        "the tick is constant"
    );
    // the flag pass is not run again: only the watcher can see the change
    store.put_set(SET, &["alice", "bob"]);
    store.put_version("ver", "2");
    run.advance(9).await;
    assert_eq!(ask(&segments, "s", "bob").await, NotMember, "not due yet");
    run.advance(1).await;
    assert_eq!(ask(&segments, "s", "bob").await, Member);
    assert_eq!(segments.stats().snapshot_loads, 2);
    // an unchanged version pulls nothing
    run.advance(10).await;
    assert_eq!(segments.stats().snapshot_loads, 2);
    // the flag pass does not read the key any more
    let reads = store.watched().len();
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(store.watched().len(), reads);
    run.end().await;
}

#[tokio::test]
async fn a_lookup_with_a_declared_version_key_drops_its_cache_on_a_bump() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_version("ver", "1");
    let registry = Arc::new(Registry::new());
    let segments = publish(&registry, &setup(&store), LOOKUP).await;
    let run = Run::start(&registry).await;
    run.advance(10).await;
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    // the writer removes alice and does not bump: the cached answer lives
    store.put_set(SET, &["bob"]);
    run.advance(10).await;
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    // a bump drops it
    store.put_version("ver", "2");
    run.advance(10).await;
    assert_eq!(ask(&segments, "s", "alice").await, NotMember);
    // a version key that is gone is a change as well, once
    store.put_set(SET, &["alice"]);
    store.remove_version("ver");
    run.advance(10).await;
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    let trips = segments.stats().round_trips;
    run.advance(10).await;
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    assert_eq!(segments.stats().round_trips, trips, "dropped once");
    run.end().await;
}

#[tokio::test]
async fn each_group_is_read_at_its_own_absolute_due_time_and_both_share_one_call() {
    let store = Arc::new(MemoryStore::new());
    store.put_version("fast-ver", "1");
    store.put_version("slow-ver", "1");
    let registry = Arc::new(Registry::new());
    let segments = publish(&registry, &setup(&store), MIXED).await;
    assert_eq!(segments.refresh().await, 0, "the first load");
    let built = store.watched().len();
    let run = Run::start(&registry).await;
    run.advance(100).await;
    let calls: Vec<Vec<String>> = store
        .watched()
        .into_iter()
        .skip(built)
        .map(|(versions, _)| versions)
        .collect();
    assert_eq!(calls.len(), 11, "one call for each due tick of the binding");
    let both = vec!["fast-ver".to_owned(), "slow-ver".to_owned()];
    let fast = vec!["fast-ver".to_owned()];
    for (at, call) in calls.iter().enumerate() {
        // both groups are due at the first poll; the slow one again at 10 s: the eleventh read of the fast one
        let want = if at == 0 || at == 10 { &both } else { &fast };
        assert_eq!(call, want, "read {}", at + 1);
    }
    run.end().await;
}

#[tokio::test]
async fn two_flag_sets_on_one_connection_each_read_on_their_own_schedule() {
    let store = Arc::new(MemoryStore::new());
    store.put_version("kf", "1");
    store.put_version("kw", "1");
    let setup = setup(&store);
    let registry = Arc::new(Registry::new());
    let handles: Vec<SegmentsHandle> = [FAST, SLOW]
        .iter()
        .map(|yaml| {
            let doc = semaffore_testhelpers::segments_document(
                &semaffore_testhelpers::segments_file(yaml),
            )
            .unwrap();
            SegmentsHandle(Arc::new(setup.build(&doc.segments)))
        })
        .collect();
    let sets = handles
        .iter()
        .enumerate()
        .map(|(at, handle)| {
            semaffore_testhelpers::flag_set(
                format!("set{at}"),
                Vec::new(),
                (BTreeMap::new(), Queries::default()),
                "v".to_owned(),
                Arc::new(AtomicU64::new(0)),
            )
            .with_segments(BTreeMap::new(), Some(handle.clone()))
        })
        .collect();
    registry.store(Snapshot::new(sets));
    let run = Run::start(&registry).await;
    run.advance(100).await;
    assert_eq!(
        reads_of(&store, "kf"),
        11,
        "the 1 s set is read each second"
    );
    assert_eq!(
        reads_of(&store, "kw"),
        2,
        "the 10 s set is not dragged to 1 s"
    );
    run.end().await;
}

#[tokio::test]
async fn a_pass_between_two_reads_does_not_move_the_due_time() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_version("ver", "1");
    let registry = Arc::new(Registry::new());
    let segments = publish(&registry, &setup(&store), LOOKUP_SLOW).await;
    let run = Run::start(&registry).await;
    assert_eq!(reads_of(&store, "ver"), 1, "the first poll is not skipped");
    run.advance(15).await;
    // the flag pass publishes at every pass, changed or not
    republish(&registry, &segments);
    run.advance(4).await;
    assert_eq!(reads_of(&store, "ver"), 1, "2 s is not due at 1.9 s");
    republish(&registry, &segments);
    run.advance(1).await;
    assert_eq!(
        reads_of(&store, "ver"),
        2,
        "read at 2 s whatever was published"
    );
    run.end().await;
}

#[tokio::test]
async fn a_snapshot_with_no_version_is_pulled_in_full_each_interval_by_the_watcher() {
    for (yaml, word) in [(NONE, "no version"), (FIXED, "a fixed value")] {
        let store = Arc::new(MemoryStore::new());
        store.put_set(SET, &["alice"]);
        let registry = Arc::new(Registry::new());
        let segments = publish(&registry, &setup(&store), yaml).await;
        assert_eq!(segments.refresh().await, 0);
        assert_eq!(segments.stats().snapshot_loads, 1, "{word}");
        let run = Run::start(&registry).await;
        store.put_set(SET, &["alice", "bob"]);
        run.advance(49).await;
        assert_eq!(
            segments.stats().snapshot_loads,
            2,
            "{word}: the first poll pulled, 5 s is not due"
        );
        run.advance(1).await;
        assert_eq!(segments.stats().snapshot_loads, 3, "{word}: pulled at 5 s");
        assert_eq!(ask(&segments, "s", "bob").await, Member, "{word}");
        run.advance(50).await;
        assert_eq!(segments.stats().snapshot_loads, 4, "{word}: and again");
        run.end().await;
    }
}

#[tokio::test]
async fn a_snapshot_with_convention_metadata_is_pulled_when_the_version_bumps() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    let key = semaffore_core::segments::meta_key("", "s");
    store.put_meta(&key, announced(1));
    let registry = Arc::new(Registry::new());
    let segments = publish(&registry, &setup(&store), NONE).await;
    assert_eq!(segments.refresh().await, 0);
    let run = Run::start(&registry).await;
    run.advance(100).await;
    assert_eq!(
        segments.stats().snapshot_loads,
        1,
        "the version did not change"
    );
    store.put_set(SET, &["alice", "bob"]);
    store.put_meta(&key, announced(2));
    run.advance(50).await;
    assert_eq!(segments.stats().snapshot_loads, 2);
    assert_eq!(ask(&segments, "s", "bob").await, Member);
    run.end().await;
}

#[tokio::test]
async fn a_version_that_cannot_be_read_is_told_by_each_rule_of_the_relay() {
    let log = capture_logs();
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_version("ver", "1");
    let registry = Arc::new(Registry::new());
    let segments = publish(&registry, &setup(&store), LOOKUP).await;
    let run = Run::start(&registry).await;
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    store.put_set(SET, &["bob"]);
    store.put_version("ver", "2");
    store.set_down(true);
    run.advance(10).await;
    assert_eq!(
        log.lines_with("version keys of lookup segments could not be read"),
        1
    );
    run.advance(10).await;
    assert_eq!(
        log.lines_with("version keys of lookup segments could not be read"),
        2,
        "a lookup version failure is told at every tick that fails"
    );
    store.set_down(false);
    assert_eq!(
        ask(&segments, "s", "alice").await,
        Member,
        "the failed read dropped nothing: the ttl bounds the answers"
    );
    run.advance(10).await;
    assert_eq!(ask(&segments, "s", "alice").await, NotMember);
    run.end().await;
}

#[tokio::test]
async fn a_snapshot_failure_is_told_once_for_each_class() {
    let log = capture_logs();
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_version("ver", "1");
    let registry = Arc::new(Registry::new());
    let segments = publish(&registry, &setup(&store), SNAPSHOT).await;
    assert_eq!(segments.refresh().await, 0);
    let run = Run::start(&registry).await;
    store.set_down(true);
    run.advance(10).await;
    run.advance(10).await;
    assert_eq!(
        log.lines_with("could not be refreshed"),
        1,
        "once while it lasts"
    );
    store.set_down(false);
    run.advance(10).await;
    store.set_down(true);
    run.advance(10).await;
    assert_eq!(
        log.lines_with("could not be refreshed"),
        2,
        "again after it cleared"
    );
    assert_eq!(
        ask(&segments, "s", "alice").await,
        Member,
        "the last good set answers"
    );
    run.end().await;
}

/// Port of the status rule of semaphore `Holder.Answer` (`StatusStale` for `failing`, the last refresh failed) as
/// `TestSegmentPassThatHangsIsReported` asserts it for the overdue set: the answers are still given from the held set
/// and say STALE; a refresh that works ends it.
#[tokio::test]
async fn a_set_whose_refresh_fails_answers_stale_until_a_refresh_works() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_version("ver", "1");
    let registry = Arc::new(Registry::new());
    let segments = publish(&registry, &setup(&store), SNAPSHOT).await;
    assert_eq!(segments.refresh().await, 0);
    let run = Run::start(&registry).await;
    let alice = serde_json::Value::String("alice".to_owned());
    let stale = |segments: Arc<Segments>| {
        let alice = alice.clone();
        async move {
            let got = segments
                .prefetch_traced(&[("s", "alice")], &Trace::off())
                .await;
            (
                got.state("s", Some(&alice)),
                got.answer("s", Some(&alice)).status == SegmentStatus::Stale,
            )
        }
    };
    assert_eq!(stale(Arc::clone(&segments)).await, (Member, false));
    store.set_down(true);
    run.advance(10).await;
    assert_eq!(
        stale(Arc::clone(&segments)).await,
        (Member, true),
        "the held set answers, and says STALE"
    );
    store.set_down(false);
    run.advance(10).await;
    assert_eq!(stale(Arc::clone(&segments)).await, (Member, false));
    run.end().await;
}
