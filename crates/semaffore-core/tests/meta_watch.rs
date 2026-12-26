//! The metadata watcher: one task for each connection reads the metadata of the segment writer off the flag pass
//! (semaphore `segmentruntime` poll of a binding, `valkeysegment` `RefreshMeta`), one call for each binding (the
//! segments of one flag set), with the state of the connection shared by all flag sets.

#![cfg(test)]

use semaffore_testhelpers::probe_store;
use semaffore_testhelpers::watch_pass;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use semaffore_core::poll::{MetaWatch, run_meta_watch};
use semaffore_core::segments::{
    Command, ConnStates, FileId, MetaRead, Reply, SdkMeta, SegmentSetup, Segments, Store,
    StoreError,
};
use semaffore_core::source::BoxFuture;
use semaffore_core::state::{Registry, SegmentsHandle, Snapshot};
use semaffore_core::trace::Trace;
use semaffore_eval::Queries;
use semaffore_rules::{SegmentLookup as _, SegmentState};
use semaffore_testhelpers::{ManualTicker, ManualWaiter, MemoryStore, Passes, capture_logs};
use tokio::sync::watch;

const ONE: &str = "segments:\n  - {name: sa, connection: a, mode: snapshot}\n";
const ONE_B: &str = "segments:\n  - {name: sb, connection: b, mode: snapshot}\n";

fn announced(version: i64) -> MetaRead {
    MetaRead::Found(SdkMeta {
        version: Some(version),
        updated_at: Some("2026-12-20T10:00:00Z".to_owned()),
        members: Some(1),
        pending: false,
        writer: semaffore_core::segments::WriterHints::default(),
    })
}

fn key_of(name: &str) -> String {
    semaffore_core::segments::meta_key("", name)
}

/// A store whose metadata read never answers. Optionally signals when entered.
struct Hangs(Option<Arc<tokio::sync::Notify>>);

impl Store for Hangs {
    fn round_trip<'a>(
        &'a self,
        _: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async { Err(StoreError::Unavailable) })
    }

    fn members<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn metadata<'a>(&'a self, _: &'a [String]) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(async move {
            if let Some(entered) = &self.0 {
                entered.notify_one();
            }
            std::future::pending().await
        })
    }

    fn version<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Ok(None) })
    }
}

fn setup(stores: &[(&str, Arc<dyn Store>)], states: ConnStates) -> SegmentSetup {
    SegmentSetup {
        call: semaffore_core::segments::CallBound::default(),
        states,
        stores: stores
            .iter()
            .map(|(name, store)| ((*name).to_owned(), Arc::clone(store)))
            .collect::<BTreeMap<_, _>>(),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    }
}

/// A registry whose flag sets each hold the segments of one document.
fn registry(setup: &SegmentSetup, documents: &[&str]) -> (Arc<Registry>, Vec<SegmentsHandle>) {
    let handles: Vec<SegmentsHandle> = documents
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
    let registry = Arc::new(Registry::new());
    registry.store(Snapshot::new(sets));
    (registry, handles)
}

/// Let the watcher run until it waits for its next tick.
async fn settled(waiter: &ManualWaiter, waits: u64) {
    while waiter.waits() < waits {
        tokio::task::yield_now().await;
    }
}

/// `ticks` ticks of the watcher (100 ms each), waiting for it after each one.
async fn advance(waiter: &ManualWaiter, passes: &Passes, ticks: u64) {
    for _ in 0..ticks {
        let next = waiter.waits().saturating_add(1);
        waiter.tick();
        settled(waiter, next).await;
        passes.idle().await;
    }
}

#[tokio::test]
async fn a_version_bump_is_seen_after_one_tick_with_no_flag_pass() {
    let store = Arc::new(MemoryStore::new());
    store.put_meta(&key_of("sa"), announced(1));
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = setup(&[("a", shared)], ConnStates::default());
    let (registry, handles) = registry(&setup, &[ONE]);
    handles.first().unwrap().0.follow_meta().await;
    assert_eq!(
        handles.first().unwrap().0.refresh().await,
        0,
        "the first load"
    );
    let waiter = Arc::new(ManualWaiter::new());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let task = {
        let (registry, waiter, hook) = (Arc::clone(&registry), Arc::clone(&waiter), passes.hook());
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
    // the first poll is due at once (semaphore `segview_test.go`: "the first poll is due at once, the next one five
    // seconds later"): the first tick arms the binding, with no spread here, and reads
    advance(&waiter, &passes, 1).await;
    assert_eq!(store.meta_calls(), 2, "the first poll is not skipped");
    let seen = handles.first().unwrap().0.meta_of("sa").unwrap();
    assert_eq!(seen.meta.version, Some(1));
    store.put_meta(&key_of("sa"), announced(2));
    advance(&waiter, &passes, 49).await;
    assert_eq!(store.meta_calls(), 2, "not due before the interval");
    advance(&waiter, &passes, 1).await;
    let seen = handles.first().unwrap().0.meta_of("sa").unwrap();
    assert_eq!(seen.meta.version, Some(2), "seen after one interval");
    assert_eq!(store.meta_calls(), 3, "one call for each due time");
    // the shutdown ends the task
    let _ = stop.send(true);
    task.await.unwrap();
}

#[tokio::test]
async fn two_flag_sets_on_one_connection_share_the_state_of_the_connection() {
    let log = capture_logs();
    let store = Arc::new(MemoryStore::new());
    store.put_meta(&key_of("sa"), MetaRead::Denied);
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let states = ConnStates::default();
    let setup = setup(&[("a", shared)], states.clone());
    let (registry, handles) = registry(&setup, &[ONE, ONE]);
    for handle in &handles {
        handle.0.follow_meta().await;
        assert_eq!(handle.0.refresh().await, 0, "the first load");
    }
    let waiter = Arc::new(ManualWaiter::new());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let task = {
        let (registry, waiter, hook) = (Arc::clone(&registry), Arc::clone(&waiter), passes.hook());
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
    advance(&waiter, &passes, 151).await;
    assert_eq!(
        store.meta_calls(),
        1,
        "the first read is denied for both flag sets, then off until the retry is due"
    );
    assert_eq!(log.lines_with("may not read the metadata"), 1);
    assert!(states.of("a").is_off());
    // a state made new (the connection settings changed) starts again
    assert!(!ConnStates::default().of("a").is_off());
    let _ = stop.send(true);
    task.await.unwrap();
}

/// Port of semaphore `TestSegmentPollPasses` and `TestSegmentPassThatHangsIsReported` (`segbinding_test.go`): the loop
/// never waits for a pass, a connection whose pass still runs is not started twice, a store that hangs delays no other
/// connection, and a pass that runs for more than twice the pull deadline is reported once as hung.
#[tokio::test]
async fn a_store_that_hangs_delays_no_other_connection_and_no_flag_pass() {
    let log = capture_logs();
    let fine = Arc::new(MemoryStore::new());
    fine.put_meta(&key_of("sb"), announced(7));
    let (hung, fine_dyn): (Arc<dyn Store>, Arc<dyn Store>) =
        (Arc::new(Hangs(None)), Arc::<MemoryStore>::clone(&fine));
    let setup = setup(&[("a", hung), ("b", fine_dyn)], ConnStates::default());
    let (registry, handles) = registry(&setup, &[ONE, ONE_B]);
    // `a` never answers its metadata read, so its set is not known and not pulled; `b` loads
    let loads = handles.get(1).unwrap();
    loads.0.follow_meta().await;
    assert_eq!(loads.0.refresh().await, 0, "the first load");
    let (wait_a, wait_b) = (Arc::new(ManualWaiter::new()), Arc::new(ManualWaiter::new()));
    let (passes_a, passes_b) = (Arc::new(Passes::default()), Arc::new(Passes::default()));
    let (stop, stopped) = watch::channel(false);
    let mut tasks = Vec::new();
    for (name, waiter, hook) in [
        ("a", &wait_a, passes_a.hook()),
        ("b", &wait_b, passes_b.hook()),
    ] {
        let (registry, waiter, stopped) =
            (Arc::clone(&registry), Arc::clone(waiter), stopped.clone());
        tasks.push(tokio::spawn(async move {
            run_meta_watch(
                MetaWatch {
                    connection: name.to_owned(),
                    registry,
                    on_pass: hook,
                    tracer: None,
                },
                waiter.as_ref(),
                |limit| limit / 2,
                stopped,
            )
            .await;
        }));
    }
    settled(&wait_a, 1).await;
    settled(&wait_b, 1).await;
    // the first tick arms both bindings with half a second of spread (the injected source): none is due yet
    advance(&wait_a, &passes_a, 1).await;
    advance(&wait_b, &passes_b, 1).await;
    assert_eq!(passes_a.started() + passes_b.started(), 0);
    // the first poll comes at the sixth tick: `a` hangs inside its pass, `b` is read
    advance(&wait_b, &passes_b, 5).await;
    for _ in 0..5 {
        let next = wait_a.waits().saturating_add(1);
        wait_a.tick();
        settled(&wait_a, next).await;
    }
    let seen = handles.get(1).unwrap().0.meta_of("sb").unwrap();
    assert_eq!(seen.meta.version, Some(7), "`b` is read while `a` hangs");
    assert_eq!(passes_a.started(), 1);
    // the clock goes on while the read hangs: the interval passes and the pass is not started twice; more than twice the
    // pull deadline (one minute) after it started the pass is hung, and it is told once
    for _ in 0..1300 {
        let next = wait_a.waits().saturating_add(1);
        wait_a.tick();
        settled(&wait_a, next).await;
    }
    assert_eq!(
        passes_a.started(),
        1,
        "the pass that still runs is not started twice"
    );
    assert_eq!(
        log.lines_with("a segment pass is hung: a store call does not return, its sets go stale"),
        1
    );
    // the connection counts as down: its state line follows the hung line, once (semaphore `TestSegmentPassThatHangsIsReported`)
    assert_eq!(
        log.lines_with("a segment store fails: its segments are STORE_ERROR or STALE"),
        1
    );
    // a flag pass of the set that follows the hanging connection is not held by the watcher; its set is still not known
    assert_eq!(handles.first().unwrap().0.refresh().await, 1);
    let _ = stop.send(true);
    for task in tasks {
        // the hung task is stopped by the signal as well
        let _ = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_metadata_failure_is_told_once_for_each_distinct_text() {
    let log = capture_logs();
    let store = Arc::new(MemoryStore::new());
    store.put_meta(&key_of("sa"), announced(1));
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = setup(&[("a", shared)], ConnStates::default());
    let (registry, handles) = registry(&setup, &[ONE]);
    handles.first().unwrap().0.follow_meta().await;
    assert_eq!(
        handles.first().unwrap().0.refresh().await,
        0,
        "the first load"
    );
    let waiter = Arc::new(ManualWaiter::new());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let task = {
        let (registry, waiter, hook) = (Arc::clone(&registry), Arc::clone(&waiter), passes.hook());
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
    store.put_meta(&key_of("sa"), MetaRead::Failed);
    advance(&waiter, &passes, 101).await;
    assert_eq!(
        log.lines_with("metadata of the segment writer could not be read"),
        1
    );
    store.put_meta(&key_of("sa"), announced(2));
    advance(&waiter, &passes, 50).await;
    store.put_meta(&key_of("sa"), MetaRead::Failed);
    advance(&waiter, &passes, 50).await;
    assert_eq!(
        log.lines_with("metadata of the segment writer could not be read"),
        2,
        "told again after a read that worked"
    );
    let _ = stop.send(true);
    task.await.unwrap();
}

/// A build reads the metadata of the segment writer once (`probeMeta`), but never waits behind a read of the watcher
/// that hangs: the connection is being read, and the watcher carries the metadata too.
#[tokio::test]
async fn a_build_does_not_wait_behind_a_hanging_watcher_read() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let hung: Arc<dyn Store> = Arc::new(Hangs(Some(Arc::clone(&entered))));
    let setup = setup(&[("a", hung)], ConnStates::default());
    let (_, handles) = registry(&setup, &[ONE, ONE]);
    let (watcher, builder) = (
        Arc::clone(&handles.first().unwrap().0),
        Arc::clone(&handles.get(1).unwrap().0),
    );
    let read = tokio::spawn(async move {
        watch_pass(&watcher, "a", semaffore_core::segments::Due::ALL, None).await
    });
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("the watcher must reach the store read");
    let unread = tokio::time::timeout(Duration::from_secs(5), builder.follow_meta())
        .await
        .expect("the build must not wait for the gate of a hanging read");
    assert_eq!(
        unread, 0,
        "a connection that is being read is the watcher's"
    );
    read.abort();
    let _ = read.await;
}

/// A store whose metadata read answers when the test lets it (one permit for each read).
struct Gated(Arc<tokio::sync::Semaphore>);

impl Store for Gated {
    fn round_trip<'a>(
        &'a self,
        _: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async { Err(StoreError::Unavailable) })
    }

    fn members<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(async move {
            if let Ok(permit) = self.0.acquire().await {
                permit.forget();
            }
            Ok(keys.iter().map(|_| announced(1)).collect())
        })
    }

    fn version<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Ok(None) })
    }
}

/// Port of semaphore `TestSerialPullsWithinTheirDeadlinesAreNotHung` (`segbinding_test.go`): three bindings of one
/// connection are read one after the other, each takes 45 s (under the 60 s pull deadline) and the pass takes 135 s in
/// all (over twice the deadline); every step tells the pass is alive, so it is not hung and no state line is told.
#[tokio::test]
async fn a_pass_of_slow_reads_that_keep_moving_is_not_hung() {
    let log = capture_logs();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let store: Arc<dyn Store> = Arc::new(Gated(Arc::clone(&gate)));
    let setup = setup(&[("a", store)], ConnStates::default());
    let docs = [
        "segments:\n  - {name: s1, connection: a, mode: snapshot}\n",
        "segments:\n  - {name: s2, connection: a, mode: snapshot}\n",
        "segments:\n  - {name: s3, connection: a, mode: snapshot}\n",
    ];
    let (registry, handles) = registry(&setup, &docs);
    for handle in &handles {
        gate.add_permits(1);
        handle.0.follow_meta().await;
        assert_eq!(handle.0.refresh().await, 0, "the first load");
    }
    let waiter = Arc::new(ManualWaiter::new());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let task = {
        let (registry, waiter, hook) = (Arc::clone(&registry), Arc::clone(&waiter), passes.hook());
        tokio::spawn(async move {
            run_meta_watch(
                MetaWatch {
                    connection: "a".to_owned(),
                    registry,
                    on_pass: hook,
                    tracer: None,
                },
                waiter.as_ref(),
                |limit| limit / 2,
                stopped,
            )
            .await;
        })
    };
    settled(&waiter, 1).await;
    ticks(&waiter, 6).await;
    assert_eq!(passes.started(), 1, "one pass reads the three bindings");
    for _ in 0..3 {
        ticks(&waiter, 450).await;
        gate.add_permits(1);
    }
    ticks(&waiter, 5).await;
    assert_eq!(
        log.lines_with("a segment pass is hung"),
        0,
        "{}",
        log.text()
    );
    assert_eq!(log.lines_with("a segment store fails"), 0);
    let _ = stop.send(true);
    task.await.unwrap();
}

/// Semaphore `checkHung`: hung is what the pass is now, so a binding that ends lifts it while the pass still runs.
#[tokio::test]
async fn a_hung_pass_that_moves_again_is_not_reported_hung() {
    let log = capture_logs();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let store: Arc<dyn Store> = Arc::new(Gated(Arc::clone(&gate)));
    let setup = setup(&[("a", store)], ConnStates::default());
    let docs = [
        "segments:\n  - {name: s1, connection: a, mode: snapshot}\n",
        "segments:\n  - {name: s2, connection: a, mode: snapshot}\n",
    ];
    let (registry, handles) = registry(&setup, &docs);
    for handle in &handles {
        gate.add_permits(1);
        handle.0.follow_meta().await;
        assert_eq!(handle.0.refresh().await, 0, "the first load");
    }
    let waiter = Arc::new(ManualWaiter::new());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let task = {
        let (registry, waiter, hook) = (Arc::clone(&registry), Arc::clone(&waiter), passes.hook());
        tokio::spawn(async move {
            run_meta_watch(
                MetaWatch {
                    connection: "a".to_owned(),
                    registry,
                    on_pass: hook,
                    tracer: None,
                },
                waiter.as_ref(),
                |limit| limit / 2,
                stopped,
            )
            .await;
        })
    };
    settled(&waiter, 1).await;
    ticks(&waiter, 1300).await;
    assert_eq!(log.lines_with("a segment pass is hung"), 1);
    assert_eq!(log.lines_with("a segment store works again"), 0);
    // the first binding ends, the second still reads
    gate.add_permits(1);
    ticks(&waiter, 5).await;
    assert_eq!(
        log.lines_with("a segment store works again"),
        1,
        "{}",
        log.text()
    );
    let _ = stop.send(true);
    task.await.unwrap();
}

/// Semaphore `probeMeta` returns at `metaOff`: the check after the start sends no metadata read while it is off.
#[tokio::test]
async fn the_check_of_the_store_leaves_the_metadata_out_while_it_is_off() {
    struct Case {
        name: &'static str,
        read: MetaRead,
        want: Option<String>,
    }
    let cases = [
        Case {
            name: "followed",
            read: announced(1),
            want: Some(key_of("sa")),
        },
        Case {
            name: "denied",
            read: MetaRead::Denied,
            want: None,
        },
    ];
    for case in cases {
        let store = Arc::new(MemoryStore::new());
        store.script_init([Some(Ok(()))]);
        store.put_meta(&key_of("sa"), case.read);
        let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
        let setup = setup(&[("a", shared)], ConnStates::default());
        let (_, handles) = registry(&setup, &[ONE]);
        let segments = &handles.first().unwrap().0;
        segments.follow_meta().await;
        probe_store(segments, "a", None).await;
        let asked: Vec<Option<String>> = store
            .init_plans()
            .into_iter()
            .map(|plan| plan.meta_key)
            .collect();
        assert_eq!(asked, [case.want], "{}", case.name);
    }
}

#[tokio::test]
async fn a_refusal_of_the_check_left_while_off_does_not_turn_the_following_off_again() {
    let store = Arc::new(MemoryStore::new());
    store.put_meta(&key_of("sa"), MetaRead::Denied);
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let states = ConnStates::default();
    let ticker = Arc::new(ManualTicker::default());
    let mut setup = setup(&[("a", shared)], states.clone());
    setup.clock = Arc::<ManualTicker>::clone(&ticker);
    let (_, handles) = registry(&setup, &[ONE]);
    let segments = &handles.first().unwrap().0;
    segments.follow_meta().await;
    assert!(states.of("a").is_off());
    store.deny_meta_check();
    store.put_meta(&key_of("sa"), announced(1));
    ticker.advance(Duration::from_mins(1));
    segments.follow_meta().await;
    assert!(!states.of("a").is_off(), "the retry is answered");
    segments.follow_meta().await;
    assert!(!states.of("a").is_off(), "the old refusal was taken");
}

/// `count` ticks of the watcher while a pass runs (the pass is not waited for).
async fn ticks(waiter: &ManualWaiter, count: u64) {
    for _ in 0..count {
        let next = waiter.waits().saturating_add(1);
        waiter.tick();
        settled(waiter, next).await;
    }
}

/// A metadata read that waits for a permit, over a memory store.
struct HeldMeta {
    inner: MemoryStore,
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

impl Store for HeldMeta {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        self.inner.round_trip(commands)
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        self.inner.members(key)
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(async move {
            self.entered.notify_one();
            self.release.acquire().await.unwrap().forget();
            self.inner.metadata(keys).await
        })
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        self.inner.version(key)
    }
}

/// A build that skips the metadata read, another reader having the connection, does not know the format of a snapshot
/// set: it pulls nothing, and serves it only once the watcher read a format that is read here.
#[tokio::test]
async fn a_build_that_skips_the_metadata_read_pulls_no_snapshot() {
    #[derive(Debug, PartialEq)]
    struct Got {
        pulls_at_build: u64,
        at_build: SegmentState,
        after_watch: SegmentState,
    }
    struct Case {
        name: &'static str,
        meta: MetaRead,
        after_watch: SegmentState,
        /// Another binding read the same metadata before: a segments file that was edited.
        read_before: bool,
        pulls_at_build: u64,
        at_build: SegmentState,
    }
    for case in [
        Case {
            name: "unsupported format",
            meta: MetaRead::Unsupported(Some(2)),
            after_watch: SegmentState::Unknown,
            read_before: false,
            pulls_at_build: 0,
            at_build: SegmentState::Unknown,
        },
        Case {
            name: "format read here",
            meta: announced(1),
            after_watch: SegmentState::Member,
            read_before: false,
            pulls_at_build: 0,
            at_build: SegmentState::Unknown,
        },
        Case {
            name: "unsupported format, read before",
            meta: MetaRead::Unsupported(Some(2)),
            after_watch: SegmentState::Unknown,
            read_before: true,
            pulls_at_build: 0,
            at_build: SegmentState::Unknown,
        },
        Case {
            name: "format read here, read before",
            meta: announced(1),
            after_watch: SegmentState::Member,
            read_before: true,
            pulls_at_build: 1,
            at_build: SegmentState::Member,
        },
    ] {
        let store = Arc::new(HeldMeta {
            inner: MemoryStore::new(),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        });
        store.inner.put_set("semaphore:segment:{sa}", &["dora"]);
        store.inner.put_meta(&key_of("sa"), case.meta);
        let shared: Arc<dyn Store> = Arc::<HeldMeta>::clone(&store);
        let setup = setup(&[("a", shared)], ConnStates::default());
        let unknown =
            "segments:\n  - {name: sa, connection: a, mode: snapshot, onError: unknown}\n";
        let (_, handles) = registry(&setup, &[unknown, unknown]);
        let (watcher, built) = (
            Arc::clone(&handles.first().unwrap().0),
            Arc::clone(&handles.get(1).unwrap().0),
        );
        if case.read_before {
            store.release.add_permits(1);
            watcher.follow_meta().await;
            store.entered.notified().await;
        }
        let watcher = Arc::clone(&watcher);
        let read = tokio::spawn(async move {
            watch_pass(&watcher, "a", semaffore_core::segments::Due::ALL, None).await
        });
        store.entered.notified().await;
        built.follow_meta().await;
        built.refresh().await;
        let pulls_at_build = built.stats().snapshot_loads;
        let at_build = ask(&built, "sa", "dora").await;
        store.release.add_permits(10);
        read.await.unwrap();
        watch_pass(&built, "a", semaffore_core::segments::Due::ALL, None).await;
        let got = Got {
            pulls_at_build,
            at_build,
            after_watch: ask(&built, "sa", "dora").await,
        };
        let want = Got {
            pulls_at_build: case.pulls_at_build,
            at_build: case.at_build,
            after_watch: case.after_watch,
        };
        assert_eq!(got, want, "{}", case.name);
    }
}

async fn ask(segments: &Segments, name: &str, id: &str) -> SegmentState {
    let got = segments.prefetch_traced(&[(name, id)], &Trace::off()).await;
    got.state(name, Some(&serde_json::Value::String(id.to_owned())))
}

/// What was last said of a metadata key goes with the last binding that follows it: a segment that comes back later is
/// not pulled by an answer the relay stopped following, however its binding was left.
#[tokio::test]
async fn an_answer_of_a_key_that_no_binding_follows_pulls_no_snapshot() {
    #[derive(Debug, PartialEq)]
    struct Got {
        pulls_at_return: u64,
        at_return: SegmentState,
        after_watch: SegmentState,
    }
    struct Case {
        name: &'static str,
        /// The binding lives on, held by a flag set that keeps none of the segment; otherwise it is dropped.
        binding_kept: bool,
    }
    const SA: &str = "segments:\n  - {name: sa, connection: a, mode: snapshot, onError: unknown}\n";
    const STATIC_SA: &str = "segments:\n  - {name: sa, members: [x]}\n";
    const SB: &str = "segments:\n  - {name: sb, connection: a, mode: snapshot}\n";
    for case in [
        Case {
            name: "every binding dropped",
            binding_kept: false,
        },
        Case {
            name: "segment left by its last flag set",
            binding_kept: true,
        },
    ] {
        let store = Arc::new(HeldMeta {
            inner: MemoryStore::new(),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(1),
        });
        store.inner.put_set("semaphore:segment:{sa}", &["dora"]);
        store.inner.put_meta(&key_of("sa"), announced(1));
        let shared: Arc<dyn Store> = Arc::<HeldMeta>::clone(&store);
        let setup = setup(&[("a", shared)], ConnStates::default());
        let keeper = case
            .binding_kept
            .then(|| listing(&setup, &[("a.yaml", STATIC_SA), ("b.yaml", SA)]));
        let holder = listing(&setup, &[("b.yaml", SA)]);
        holder.follow_meta().await;
        holder.refresh().await;
        assert_eq!(ask(&holder, "sa", "dora").await, SegmentState::Member);
        store.entered.notified().await;
        drop(holder);
        if let Some(keeper) = &keeper {
            // the watcher of the binding that lives on releases what no flag set holds any more
            released(keeper).await;
        }
        store
            .inner
            .put_meta(&key_of("sa"), MetaRead::Unsupported(Some(2)));
        let (_, handles) = registry(&setup, &[SB]);
        let busy = Arc::clone(&handles.first().unwrap().0);
        let read = tokio::spawn(async move {
            watch_pass(&busy, "a", semaffore_core::segments::Due::ALL, None).await
        });
        store.entered.notified().await;
        let back = listing(&setup, &[("b.yaml", SA)]);
        let before = back.stats().snapshot_loads;
        back.follow_meta().await;
        back.refresh().await;
        let pulls_at_return = back.stats().snapshot_loads.saturating_sub(before);
        let at_return = ask(&back, "sa", "dora").await;
        store.release.add_permits(10);
        read.await.unwrap();
        watch_pass(&back, "a", semaffore_core::segments::Due::ALL, None).await;
        let got = Got {
            pulls_at_return,
            at_return,
            after_watch: ask(&back, "sa", "dora").await,
        };
        let want = Got {
            pulls_at_return: 0,
            at_return: SegmentState::Unknown,
            after_watch: SegmentState::Unknown,
        };
        assert_eq!(got, want, "{}", case.name);
    }
}

/// What a lookup read of a key is the newest answer of it: a snapshot that is built while the connection is read pulls
/// by it, not by the older answer that another snapshot was given.
#[tokio::test]
async fn what_a_lookup_read_of_a_key_is_what_a_later_snapshot_pulls_by() {
    const SNAPSHOT: &str =
        "segments:\n  - {name: sa, connection: a, mode: snapshot, onError: unknown}\n";
    const LOOKUP: &str = "segments:\n  - {name: sa, connection: a, mode: lookup}\n";
    const SB: &str = "segments:\n  - {name: sb, connection: a, mode: snapshot}\n";
    let store = Arc::new(HeldMeta {
        inner: MemoryStore::new(),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(1),
    });
    store.inner.put_set("semaphore:segment:{sa}", &["dora"]);
    store.inner.put_meta(&key_of("sa"), announced(1));
    let shared: Arc<dyn Store> = Arc::<HeldMeta>::clone(&store);
    let setup = setup(&[("a", shared)], ConnStates::default());
    let first = listing(&setup, &[("first.yaml", SNAPSHOT)]);
    first.follow_meta().await;
    store.entered.notified().await;
    store
        .inner
        .put_meta(&key_of("sa"), MetaRead::Unsupported(Some(2)));
    store.release.add_permits(1);
    let lookup = listing(&setup, &[("lookup.yaml", LOOKUP)]);
    lookup.follow_meta().await;
    store.entered.notified().await;
    let (_, handles) = registry(&setup, &[SB]);
    let busy = Arc::clone(&handles.first().unwrap().0);
    let read = tokio::spawn(async move {
        watch_pass(&busy, "a", semaffore_core::segments::Due::ALL, None).await
    });
    store.entered.notified().await;
    let later = listing(&setup, &[("later.yaml", SNAPSHOT)]);
    later.follow_meta().await;
    later.refresh().await;
    let got = (
        later.stats().snapshot_loads,
        ask(&later, "sa", "dora").await,
    );
    store.release.add_permits(10);
    read.await.unwrap();
    assert_eq!(got, (0, SegmentState::Unknown));
}

/// The segments of one flag set that lists `files` in this order, each a key and its text.
fn listing(setup: &SegmentSetup, files: &[(&str, &str)]) -> Arc<Segments> {
    let mut definitions = Vec::new();
    let mut read = Vec::new();
    for (key, yaml) in files {
        let body = semaffore_testhelpers::segments_file(yaml);
        let doc = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
        definitions.extend(doc.segments.iter().cloned());
        read.push((FileId::new("files", key, body.as_bytes()), doc));
    }
    Arc::new(setup.build(&definitions).checked_by_object(setup, &read))
}

/// Run the watcher of the flag set that holds `segments` until its first tick has ended.
async fn released(segments: &Arc<Segments>) {
    let set = semaffore_testhelpers::flag_set(
        "keeper".to_owned(),
        Vec::new(),
        (BTreeMap::new(), Queries::default()),
        "v".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
    .with_segments(BTreeMap::new(), Some(SegmentsHandle(Arc::clone(segments))));
    let registry = Arc::new(Registry::new());
    registry.store(Snapshot::new(vec![set]));
    let waiter = Arc::new(ManualWaiter::default());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let watched = MetaWatch {
        connection: "a".to_owned(),
        registry,
        on_pass: passes.hook(),
        tracer: None,
    };
    let task = tokio::spawn({
        let waiter = Arc::clone(&waiter);
        async move { run_meta_watch(watched, waiter.as_ref(), |_| Duration::ZERO, stopped).await }
    });
    settled(&waiter, 1).await;
    advance(&waiter, &passes, 1).await;
    stop.send(true).unwrap();
    task.await.unwrap();
}

/// A set in an unsupported format is not pulled, so it is no reason to refresh sooner than every five seconds, which
/// would pull every other set of the connection in full each time.
#[tokio::test]
async fn an_unsupported_snapshot_that_never_loaded_does_not_hasten_the_refresh() {
    let store = Arc::new(MemoryStore::new());
    store.put_meta(&key_of("sa"), MetaRead::Unsupported(Some(2)));
    store.put_set("semaphore:segment:{sc}", &["dora"]);
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = setup(&[("a", shared)], ConnStates::default());
    let two = "segments:\n  - {name: sa, connection: a, mode: snapshot}\n  - {name: sc, connection: a, mode: snapshot}\n";
    let (registry, handles) = registry(&setup, &[two]);
    let segments = &handles.first().unwrap().0;
    segments.follow_meta().await;
    segments.refresh().await;
    let waiter = Arc::new(ManualWaiter::new());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let task = {
        let (waiter, hook) = (Arc::clone(&waiter), passes.hook());
        tokio::spawn(async move {
            let watch = MetaWatch {
                connection: "a".to_owned(),
                registry,
                on_pass: hook,
                tracer: None,
            };
            run_meta_watch(watch, waiter.as_ref(), |_| Duration::ZERO, stopped).await;
        })
    };
    settled(&waiter, 1).await;
    advance(&waiter, &passes, 1).await;
    let pulled = segments.stats().snapshot_loads;
    advance(&waiter, &passes, 49).await;
    assert_eq!(
        segments.stats().snapshot_loads,
        pulled,
        "not due before the interval"
    );
    advance(&waiter, &passes, 1).await;
    assert_eq!(segments.stats().snapshot_loads, pulled.saturating_add(1));
    let _ = stop.send(true);
    task.await.unwrap();
}
