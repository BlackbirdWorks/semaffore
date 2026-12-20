//! The declared version keys (`version.key`, `version.interval`) are read by the watcher of the connection, not by the
//! flag pass (semaphore `segmentruntime` `segBinding.poll`, `Resolver.RefreshVersions`, `SetVersion`, `forgetOn`): the
//! loop wakes at the shortest interval of the connection, the snapshot segments and the lookup segments are read when
//! their own due time has come, and one call carries every read of a tick.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use semaffore_config::SegmentsDocument;
use semaffore_core::poll::run_meta_watch;
use semaffore_core::segments::{ConnStates, SegmentSetup, Segments, Store};
use semaffore_core::state::{FlagSetState, Registry, SegmentsHandle, Snapshot};
use semaffore_eval::Queries;
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::{ManualTicker, ManualWaiter, MemoryStore, capture_logs};
use tokio::sync::watch;

const SET: &str = "semaphore:segment:{s}";
const SNAPSHOT: &str =
    "segments:\n  - {name: s, connection: a, mode: snapshot, version: {key: ver, interval: 1s}}\n";
const LOOKUP: &str = "segments:\n  - {name: s, connection: a, mode: lookup, lru: {hold: false}, version: {key: ver, interval: 1s}}\n";
const LOOKUP_SLOW: &str = "segments:\n  - {name: s, connection: a, mode: lookup, lru: {hold: false}, version: {key: ver, interval: 2s}}\n";
const MIXED: &str = "segments:\n  - {name: fast, connection: a, mode: snapshot, version: {key: fast-ver, interval: 1s}}\n  - {name: slow, connection: a, mode: lookup, version: {key: slow-ver, interval: 10s}}\n";

fn setup(store: &Arc<MemoryStore>) -> SegmentSetup {
    let shared: Arc<dyn Store> = store.clone();
    SegmentSetup {
        states: ConnStates::default(),
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
    }
}

/// Publish one flag set that uses the segments of `yaml`; the first read is the one the loader makes at build.
async fn publish(registry: &Registry, setup: &SegmentSetup, yaml: &str) -> Arc<Segments> {
    let doc = SegmentsDocument::from_yaml(yaml).unwrap();
    let built = setup.build(&doc.segments);
    built.follow_meta().await;
    let handle = SegmentsHandle(Arc::new(built));
    let set = FlagSetState::new(
        "set".to_owned(),
        Vec::new(),
        BTreeMap::new(),
        Queries::default(),
        "v".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
    .with_segments(BTreeMap::new(), Some(handle.clone()));
    registry.store(Snapshot::new(vec![set]));
    handle.0
}

async fn ask(segments: &Segments, name: &str, id: &str) -> SegmentState {
    let got = segments.prefetch(&[(name, id)]).await;
    got.state(name, Some(&serde_json::Value::String(id.to_owned())))
}

async fn settled(waiter: &ManualWaiter, waits: u64) {
    while waiter.waits() < waits {
        tokio::task::yield_now().await;
    }
}

struct Run {
    waiter: Arc<ManualWaiter>,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl Run {
    async fn start(registry: &Arc<Registry>) -> Self {
        let waiter = Arc::new(ManualWaiter::new());
        let (stop, stopped) = watch::channel(false);
        let task = {
            let (registry, waiter) = (Arc::clone(registry), Arc::clone(&waiter));
            tokio::spawn(async move {
                run_meta_watch("a", registry, waiter.as_ref(), stopped).await;
            })
        };
        settled(&waiter, 1).await;
        Self { waiter, stop, task }
    }

    /// One tick: let the wait end, and wait until the watcher waits again.
    async fn tick(&self, waits: u64) {
        self.waiter.tick();
        settled(&self.waiter, waits).await;
    }

    async fn end(self) {
        let _ = self.stop.send(true);
        self.task.await.unwrap();
    }
}

#[tokio::test]
async fn a_declared_snapshot_version_is_followed_after_one_tick_with_no_flag_pass() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_version("ver", "1");
    let registry = Arc::new(Registry::new());
    let segments = publish(&registry, &setup(&store), SNAPSHOT).await;
    assert_eq!(segments.refresh().await, 0, "the first load");
    assert_eq!(
        segments.stats().snapshot_loads,
        1,
        "the version of the build is the one it was loaded under"
    );
    let run = Run::start(&registry).await;
    assert_eq!(
        run.waiter.delays(),
        vec![Duration::from_secs(1)],
        "the tick is the interval of the definition"
    );
    // the flag pass is not run again: only the watcher can see the change
    store.put_set(SET, &["alice", "bob"]);
    store.put_version("ver", "2");
    assert_eq!(ask(&segments, "s", "bob").await, NotMember);
    run.tick(2).await;
    assert_eq!(ask(&segments, "s", "bob").await, Member);
    assert_eq!(segments.stats().snapshot_loads, 2);
    // an unchanged version pulls nothing
    run.tick(3).await;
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
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    // the writer removes alice and does not bump: the cached answer lives
    store.put_set(SET, &["bob"]);
    run.tick(2).await;
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    // the same version again drops nothing; a bump does
    store.put_version("ver", "2");
    run.tick(3).await;
    assert_eq!(ask(&segments, "s", "alice").await, NotMember);
    // a version key that is gone is a change as well, once
    store.put_set(SET, &["alice"]);
    store.remove_version("ver");
    run.tick(4).await;
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    let trips = segments.stats().round_trips;
    run.tick(5).await;
    assert_eq!(ask(&segments, "s", "alice").await, Member);
    assert_eq!(segments.stats().round_trips, trips, "dropped once");
    run.end().await;
}

#[tokio::test]
async fn each_group_is_read_when_its_own_interval_is_due_and_both_share_one_call() {
    let store = Arc::new(MemoryStore::new());
    store.put_version("fast-ver", "1");
    store.put_version("slow-ver", "1");
    let registry = Arc::new(Registry::new());
    let _segments = publish(&registry, &setup(&store), MIXED).await;
    let built = store.watched().len();
    let run = Run::start(&registry).await;
    for round in 2..=12 {
        run.tick(round).await;
    }
    assert_eq!(
        run.waiter.delays(),
        vec![Duration::from_secs(1); 12],
        "the loop wakes at the shortest interval"
    );
    let calls: Vec<Vec<String>> = store
        .watched()
        .into_iter()
        .skip(built)
        .map(|(versions, _)| versions)
        .collect();
    assert_eq!(calls.len(), 11, "one call for each tick");
    let both = vec!["fast-ver".to_owned(), "slow-ver".to_owned()];
    let fast = vec!["fast-ver".to_owned()];
    for (at, call) in calls.iter().enumerate() {
        // the slow group is due at the first tick and then each 10 s: at the first and the 11th
        let want = if at == 0 || at == 10 { &both } else { &fast };
        assert_eq!(call, want, "tick {}", at + 1);
    }
    run.end().await;
}

#[tokio::test]
async fn a_version_that_cannot_be_read_keeps_the_old_one_and_is_told() {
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
    run.tick(2).await;
    assert_eq!(
        log.lines_with("could not be read"),
        1,
        "told once for the tick"
    );
    store.set_down(false);
    assert_eq!(
        ask(&segments, "s", "alice").await,
        Member,
        "the failed read dropped nothing: the ttl bounds the answers"
    );
    run.tick(3).await;
    assert_eq!(ask(&segments, "s", "alice").await, NotMember);
    assert_eq!(log.lines_with("could not be read"), 1);
    run.end().await;
}

#[tokio::test]
async fn a_reload_that_changes_the_interval_takes_effect() {
    let store = Arc::new(MemoryStore::new());
    store.put_set(SET, &["alice"]);
    store.put_version("ver", "1");
    let setup = setup(&store);
    let registry = Arc::new(Registry::new());
    let _before = publish(&registry, &setup, LOOKUP).await;
    let run = Run::start(&registry).await;
    let _after = publish(&registry, &setup, LOOKUP_SLOW).await;
    settled(&run.waiter, 2).await;
    assert_eq!(
        run.waiter.delays(),
        vec![Duration::from_secs(1), Duration::from_secs(2)],
        "the wait that ran is cut and begins again with the new interval"
    );
    run.end().await;
}
