//! A pull of a snapshot set takes the place of the held one only when the members differ.

use semaffore_testhelpers::segment_stats;
use std::collections::BTreeMap;
use std::sync::Arc;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, mpsc};
use std::time::Duration;

use futures_util::FutureExt as _;
use rstest::rstest;
use semaffore_core::{
    BoxFuture, Command, ConnStates, Due, FileId, Members, MetaRead, Registry, Reply, SegmentSetup,
    Segments, SegmentsHandle, Snapshot, Store, StoreError, Trace, default_key,
};
use semaffore_eval::Queries;
use semaffore_rules::SegmentLookup as _;
use semaffore_rules::SegmentState::{self, Member, NotMember, Unknown};
use semaffore_segments::{MetaWatch, run_meta_watch};
use semaffore_testhelpers::{
    ManualTicker, ManualWaiter, MemoryStore, Passes, watch_pass, within_test_timeout,
};
use tokio::runtime::Runtime;
use tokio::sync::watch;
use tokio::task::JoinHandle;

async fn states_of(segments: &Segments) -> [SegmentState; 2] {
    let mut got = [NotMember; 2];
    for (state, id) in got.iter_mut().zip(["alice", "bob"]) {
        let held = segments.prefetch_traced(&[("s", id)], &Trace::off()).await;
        *state = held.state("s", Some(&serde_json::Value::from(id)));
    }
    got
}

/// What the writer leaves in the store before the next pull; `installed` whether the pull puts a new set in place.
#[rstest]
#[case::the_same_members(&["alice"], false, [Member, NotMember])]
#[case::the_same_members_written_twice(&["alice", "alice"], false, [Member, NotMember])]
#[case::one_member_more(&["alice", "bob"], true, [Member, Member])]
#[case::another_member_in_its_place(&["bob"], true, [NotMember, Member])]
#[case::no_member_left(&[], true, [NotMember, NotMember])]
#[tokio::test]
async fn a_pull_installs_a_set_only_when_it_differs(
    #[case] written: &[&str],
    #[case] installed: bool,
    #[case] want: [SegmentState; 2],
) {
    let store = Arc::new(MemoryStore::new());
    let key = default_key("", "s", semaffore_config::Layout::Set);
    store.put_set(&key, &["alice"]);
    store.put_version("ver", "1");
    let states = ConnStates::default();
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = SegmentSetup {
        states: states.clone(),
        call: semaffore_core::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let body = semaffore_testhelpers::segments_file(
        "segments:\n  - {name: s, connection: a, mode: snapshot, version: {key: ver, interval: 1s}}\n",
    );
    let document = semaffore_testhelpers::segments_document(&body).unwrap();
    let segments = setup.build(&document.segments);
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(states.members_installed().now_or_never(), Some(()));
    let _ = segments.watch_due("a", Duration::ZERO, &mut |_| Duration::ZERO);
    let reads = store.set_reads();

    store.put_set(&key, written);
    store.put_version("ver", "2");
    assert_eq!(watch_pass(&segments, "a", Due::ALL, None).await, 0);

    assert_eq!(store.set_reads().saturating_sub(reads), 1);
    assert_eq!(
        states.members_installed().now_or_never().is_some(),
        installed
    );
    assert_eq!(states.members_installed().now_or_never(), None);
    assert_eq!(states_of(&segments).await, want);
}

/// An empty set whose key then goes away is read the same, yet installed as missing: it is still one set in memory.
#[rstest]
#[tokio::test]
async fn a_set_installed_again_is_counted_once() {
    let store = Arc::new(MemoryStore::new());
    let key = default_key("", "s", semaffore_config::Layout::Set);
    store.put_set(&key, &[]);
    store.put_version("ver", "1");
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let body = semaffore_testhelpers::segments_file(
        "segments:\n  - {name: s, connection: a, mode: snapshot, missingKey: notMember, version: {key: ver, interval: 1s}}\n",
    );
    let document = semaffore_testhelpers::segments_document(&body).unwrap();
    let segments = setup.build(&document.segments);
    assert_eq!(segments.refresh().await, 0);
    let _ = segments.watch_due("a", Duration::ZERO, &mut |_| Duration::ZERO);

    store.remove_set(&key);
    store.put_version("ver", "2");
    assert_eq!(watch_pass(&segments, "a", Due::ALL, None).await, 0);

    assert_eq!(segment_stats(&segments).snapshot_sets, 1);
}

/// A set read that is answered in the poll that asks for it: when [`Counted::reads`] has risen, the pass that read it
/// has gone on to the comparison.
struct Counted {
    ids: Mutex<Vec<&'static str>>,
    reads: AtomicU64,
    rest: MemoryStore,
}

impl Store for Counted {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        self.rest.round_trip(commands)
    }

    fn members<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<Members>, StoreError>> {
        let set = self.ids.lock().unwrap().iter().collect();
        self.reads.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { Ok(Some(set)) })
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        self.rest.metadata(keys)
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        self.rest.version(key)
    }
}

/// The segments of a flag set, from a segments file that other flag sets and later reloads share.
fn from_file(setup: &SegmentSetup, yaml: &str) -> Arc<Segments> {
    let body = semaffore_testhelpers::segments_file(yaml);
    let file = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
    let id = FileId::new("files", "s.yaml", body.as_bytes());
    Arc::new(
        setup
            .build(&file.segments)
            .checked_by_object(setup, &[(id, Arc::clone(&file))]),
    )
}

async fn state_of_alice(segments: &Segments) -> SegmentState {
    let held = segments
        .prefetch_traced(&[("s", "alice")], &Trace::off())
        .await;
    held.state("s", Some(&serde_json::Value::from("alice")))
}

/// A watcher whose first pull of `s` waits at its comparison: the test holds the one blocking thread of the runtime
/// (see [`one_blocking_thread`]) until it drops `open`.
struct HeldPull {
    store: Arc<Counted>,
    setup: SegmentSetup,
    registry: Arc<Registry>,
    waiter: Arc<ManualWaiter>,
    passes: Arc<Passes>,
    stop: watch::Sender<bool>,
    watcher: JoinHandle<()>,
    open: mpsc::Sender<()>,
    occupied: JoinHandle<Result<(), mpsc::RecvError>>,
}

const HELD_FILE: &str = "segments:\n  - {name: s, connection: a, mode: snapshot, onError: unknown, \
                         version: {key: ver, interval: 1s}}\n";

fn one_blocking_thread() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap()
}

async fn until(what: &str, done: impl Fn() -> bool + Send + Sync) {
    within_test_timeout(what, async {
        while !done() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

/// The store holds `alice`, and `written` once the set is `loaded` (when it is): then the watcher pulls it, and the
/// comparison is queued behind the thread that is held.
async fn held_pull(loaded: bool, written: &[&'static str]) -> HeldPull {
    let store = Arc::new(Counted {
        ids: Mutex::new(vec!["alice"]),
        reads: AtomicU64::new(0),
        rest: MemoryStore::new(),
    });
    store.rest.put_version("ver", "1");
    let shared: Arc<dyn Store> = Arc::<Counted>::clone(&store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let first = from_file(&setup, HELD_FILE);
    if loaded {
        assert_eq!(first.refresh().await, 0);
    }
    let registry = Arc::new(Registry::default());
    registry.store(snapshot_of(first));

    let (open, gate) = mpsc::channel::<()>();
    let occupied = tokio::task::spawn_blocking(move || gate.recv());
    *store.ids.lock().unwrap() = written.to_vec();
    store.rest.put_version("ver", "2");
    let waiter = Arc::new(ManualWaiter::new());
    let passes = Arc::new(Passes::default());
    let (stop, watcher) = start_watcher(&registry, &waiter, &passes);
    let read_before = store.reads.load(Ordering::SeqCst);
    waiter.tick();
    until("the read of the watcher", || {
        store.reads.load(Ordering::SeqCst) > read_before
    })
    .await;
    HeldPull {
        store,
        setup,
        registry,
        waiter,
        passes,
        stop,
        watcher,
        open,
        occupied,
    }
}

fn snapshot_of(segments: Arc<Segments>) -> Snapshot {
    let set = semaffore_testhelpers::flag_set(
        "one".to_owned(),
        Vec::new(),
        (BTreeMap::new(), Queries::default()),
        "v".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
    .with_segments(BTreeMap::new(), Some(SegmentsHandle(segments)));
    semaffore_testhelpers::snapshot_of(vec![set])
}

fn start_watcher(
    registry: &Arc<Registry>,
    waiter: &Arc<ManualWaiter>,
    passes: &Arc<Passes>,
) -> (watch::Sender<bool>, JoinHandle<()>) {
    let (stop, stopped) = watch::channel(false);
    let meta = MetaWatch {
        connection: "a".to_owned(),
        registry: Arc::clone(registry),
        on_pass: passes.hook(),
        tracer: None,
    };
    let waiter = Arc::clone(waiter);
    let watcher = tokio::spawn(async move {
        run_meta_watch(meta, waiter.as_ref(), |_| Duration::ZERO, stopped).await;
    });
    (stop, watcher)
}

impl HeldPull {
    /// The flag set goes, the watcher lets go of it at its next tick while its pass still waits, and a reload takes the
    /// segment anew, which forgets what was read for it.
    async fn reload_takes_it_anew(&self) -> Arc<Segments> {
        self.registry
            .store(semaffore_testhelpers::snapshot_of(Vec::new()));
        let next = self.waiter.waits().saturating_add(1);
        self.waiter.tick();
        until("the next tick", || self.waiter.waits() >= next).await;
        let again = from_file(&self.setup, HELD_FILE);
        assert_eq!(self.passes.started(), 1);
        again
    }
}

/// A set that was loaded, forgotten while the watcher compares the next one.
#[rstest]
#[case::the_same_members(&["alice"], Member)]
#[case::other_members(&["bob"], NotMember)]
fn a_set_forgotten_while_it_is_compared_is_not_installed(
    #[case] written: &[&'static str],
    #[case] read_anew: SegmentState,
) {
    one_blocking_thread().block_on(async {
        let held = held_pull(true, written).await;
        let again = held.reload_takes_it_anew().await;

        drop(held.open);
        assert!(
            held.occupied.await.unwrap().is_err(),
            "the gate was dropped"
        );
        within_test_timeout("the pass", held.passes.idle())
            .await
            .unwrap();

        assert_eq!(segment_stats(&again).snapshot_sets, 0);
        assert_eq!(state_of_alice(&again).await, Unknown);
        assert_eq!(again.refresh().await, 0);
        assert_eq!(state_of_alice(&again).await, read_anew);
        held.stop.send(true).unwrap();
        held.watcher.await.unwrap();
    });
}

/// The pull held is the first load: the flag set that takes the segment anew starts its own read, and never takes the
/// end of the discarded one for a load.
#[rstest]
#[case::the_same_members(&["alice"], Member)]
#[case::other_members(&["bob"], NotMember)]
fn a_first_load_forgotten_while_it_is_compared_is_read_anew(
    #[case] written_anew: &[&'static str],
    #[case] want: SegmentState,
) {
    one_blocking_thread().block_on(async {
        let held = held_pull(false, &["alice"]).await;
        let again = held.reload_takes_it_anew().await;
        *held.store.ids.lock().unwrap() = written_anew.to_vec();
        let mut refresh = Box::pin(again.refresh());
        assert_eq!((&mut refresh).now_or_never(), None);

        drop(held.open);
        assert!(
            held.occupied.await.unwrap().is_err(),
            "the gate was dropped"
        );
        let failed = within_test_timeout("the first load", refresh)
            .await
            .unwrap();
        within_test_timeout("the pass", held.passes.idle())
            .await
            .unwrap();

        assert_eq!((failed, state_of_alice(&again).await), (0, want));
        assert_eq!(segment_stats(&again).snapshot_sets, 1);
        held.stop.send(true).unwrap();
        held.watcher.await.unwrap();
    });
}

/// The watcher gathers the segments of a snapshot once, and keeps no replaced snapshot alive until its next tick.
#[rstest]
#[tokio::test]
async fn a_replaced_snapshot_is_not_kept_by_the_watcher() {
    let held = held_pull(false, &["alice"]).await;
    drop(held.open);
    within_test_timeout("the pass", held.passes.idle())
        .await
        .unwrap();
    let replaced = Arc::downgrade(&held.registry.load());

    held.registry
        .store(semaffore_testhelpers::snapshot_of(Vec::new()));

    assert_eq!(replaced.strong_count(), 0);
    held.stop.send(true).unwrap();
    held.watcher.await.unwrap();
}
