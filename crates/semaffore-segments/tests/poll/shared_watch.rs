//! A flag set that keeps an earlier content of a segments file beside one that follows the file each have a binding of
//! it: what both serve the same way is read once in a pass of the watcher (semaphore `segshare.go`,
//! `segfrozenshare_test.go`).

use rstest::rstest;
use semaffore_core::{
    CallBound, ConnStates, FileId, MetaRead, Registry, SegmentSetup, Segments, SegmentsHandle,
    Store, Trace,
};
use semaffore_eval::Queries;
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_rules::SegmentStatus;
use semaffore_segments::{MetaWatch, run_meta_watch};
use semaffore_testhelpers::snapshot_of;
use semaffore_testhelpers::{
    ManualTicker, ManualWaiter, MemoryStore, Passes, announced, within_test_timeout,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

const SET: &str = "semaphore:segment:{s}";
const META: &str = "semaphore:segment:{s}:meta";
const VERSION: &str = "ver";
const LOOKUP: &str = "  - {name: s, connection: a, mode: lookup, lru: {hold: false}, version: {key: ver, interval: 1s}}\n";
const SNAPSHOT: &str =
    "  - {name: s, connection: a, mode: snapshot, version: {key: ver, interval: 1s}}\n";
const FOLLOWS_META: &str = "  - {name: s, connection: a, mode: snapshot}\n";
/// What makes the second content of a file another one.
const OTHER: &str = "  - {name: other, members: [zed]}\n";

struct Rig {
    store: Arc<MemoryStore>,
    setup: SegmentSetup,
    registry: Arc<Registry>,
    clock: Arc<ManualTicker>,
}

impl Rig {
    fn new() -> Self {
        Self::announcing(Some(1))
    }

    /// A store whose writer announces this version in the metadata of the set; with none there is no metadata item.
    fn announcing(announces: Option<i64>) -> Self {
        let store = Arc::new(MemoryStore::new());
        store.put_set(SET, &["alice"]);
        store.put_version(VERSION, "1");
        if let Some(version) = announces {
            store.put_meta(META, announced(version));
        }
        let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
        let clock = Arc::new(ManualTicker::default());
        let setup = SegmentSetup {
            states: ConnStates::default(),
            call: CallBound::default(),
            stores: BTreeMap::from([("a".to_owned(), shared)]),
            prefixes: BTreeMap::new(),
            clock: Arc::<ManualTicker>::clone(&clock),
            lru: None,
            max_id: 0,
            normalize: semaffore_core::Normalize::None,
        };
        Self {
            store,
            setup,
            registry: Arc::new(Registry::default()),
            clock,
        }
    }

    /// The segments that a flag set takes of one content of the file.
    async fn content(&self, segments: &str) -> Arc<Segments> {
        let (built, failed) = self.built(segments).await;
        assert_eq!(failed, 0);
        built
    }

    /// [`Rig::content`], with the number of sets whose first load failed.
    async fn built(&self, segments: &str) -> (Arc<Segments>, usize) {
        let body = semaffore_testhelpers::segments_file(&format!("segments:\n{segments}"));
        let file = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
        let files = [(
            FileId::new("audiences", "s.yaml", body.as_bytes()),
            Arc::clone(&file),
        )];
        let built = self
            .setup
            .build(&file.segments)
            .checked_by_object(&self.setup, &files);
        built.follow_meta().await;
        let failed = built.refresh().await;
        (Arc::new(built), failed)
    }

    /// Publish one flag set for each of the segments, in this order.
    fn publish(&self, sets: &[&Arc<Segments>]) {
        let sets = sets
            .iter()
            .enumerate()
            .map(|(at, segments)| {
                semaffore_testhelpers::flag_set(
                    format!("set{at}"),
                    Vec::new(),
                    (BTreeMap::new(), Queries::default()),
                    "v".to_owned(),
                    Arc::new(AtomicU64::new(0)),
                )
                .with_segments(BTreeMap::new(), Some(SegmentsHandle(Arc::clone(segments))))
            })
            .collect();
        self.registry.store(snapshot_of(sets));
    }

    fn version_reads(&self) -> usize {
        self.store
            .watched()
            .iter()
            .flat_map(|(versions, _)| versions)
            .filter(|read| read.as_str() == VERSION)
            .count()
    }
}

/// Two contents of the file, the second built while the first is held, and the watcher polling the first alone for
/// a while, so that the two start out of step. `frozen_first` gives the order in which the two are polled.
struct Beside {
    rig: Rig,
    frozen: Arc<Segments>,
    live: Arc<Segments>,
    run: Run,
}

impl Beside {
    async fn start(definition: &str, frozen_first: bool) -> Self {
        Self::over(Rig::new(), definition, frozen_first).await
    }

    async fn over(rig: Rig, definition: &str, frozen_first: bool) -> Self {
        let frozen = rig.content(definition).await;
        rig.publish(&[&frozen]);
        let run = Run::start(&rig).await;
        run.advance(3).await;
        let live = rig.content(&format!("{definition}{OTHER}")).await;
        if frozen_first {
            rig.publish(&[&frozen, &live]);
        } else {
            rig.publish(&[&live, &frozen]);
        }
        Self {
            rig,
            frozen,
            live,
            run,
        }
    }
}

async fn ask(segments: &Segments, id: &str) -> (SegmentState, SegmentStatus) {
    let got = segments.prefetch_traced(&[("s", id)], &Trace::off()).await;
    let value = serde_json::Value::String(id.to_owned());
    (
        got.state("s", Some(&value)),
        got.answer("s", Some(&value)).status,
    )
}

struct Run {
    waiter: Arc<ManualWaiter>,
    passes: Arc<Passes>,
    stop: CancellationToken,
    task: tokio::task::JoinHandle<()>,
    /// The time of the relay, which moves with the ticks.
    clock: Arc<ManualTicker>,
}

impl Run {
    async fn start(rig: &Rig) -> Self {
        Self::spread(rig, Duration::ZERO).await
    }

    /// The first binding polls at once; each one that comes later waits `spread` before its first poll.
    async fn spread(rig: &Rig, spread: Duration) -> Self {
        let waiter = Arc::new(ManualWaiter::new());
        let passes = Arc::new(Passes::default());
        let stop = CancellationToken::new();
        let stopped = stop.clone();
        let task = {
            let (registry, waiter, hook) = (
                Arc::clone(&rig.registry),
                Arc::clone(&waiter),
                passes.hook(),
            );
            let mut first_poll = Duration::ZERO;
            tokio::spawn(async move {
                run_meta_watch(
                    MetaWatch {
                        connection: "a".to_owned(),
                        registry,
                        on_pass: hook,
                        tracer: None,
                    },
                    waiter.as_ref(),
                    move |_| std::mem::replace(&mut first_poll, spread),
                    stopped,
                )
                .await;
            })
        };
        let run = Self {
            waiter,
            passes,
            stop,
            task,
            clock: Arc::clone(&rig.clock),
        };
        run.settled(1).await;
        run.advance(1).await;
        run
    }

    async fn settled(&self, waits: u64) {
        within_test_timeout("the next wait of the watcher", async {
            while self.waiter.waits() < waits {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    /// `ticks` ticks of the watcher (100 ms each).
    async fn advance(&self, ticks: u64) {
        for _ in 0..ticks {
            let next = self.waiter.waits().saturating_add(1);
            self.clock.advance(Duration::from_millis(100));
            self.waiter.tick();
            self.settled(next).await;
            self.passes.idle().await;
        }
    }

    async fn end(self) {
        self.stop.cancel();
        self.task.await.unwrap();
    }
}

#[rstest]
#[case::lookup_frozen_first(LOOKUP, true)]
#[case::lookup_frozen_last(LOOKUP, false)]
#[case::snapshot_frozen_first(SNAPSHOT, true)]
#[case::snapshot_frozen_last(SNAPSHOT, false)]
#[tokio::test]
async fn a_shared_version_key_is_read_once_an_interval(
    #[case] definition: &str,
    #[case] frozen_first: bool,
) {
    let beside = Beside::start(definition, frozen_first).await;
    beside.run.advance(20).await;
    let from = beside.rig.version_reads();
    beside.run.advance(40).await;
    assert_eq!(beside.rig.version_reads().saturating_sub(from), 4);
    beside.run.end().await;
}

#[rstest]
#[case::frozen_first(SNAPSHOT, true)]
#[case::frozen_last(SNAPSHOT, false)]
#[case::follows_the_metadata_frozen_first(FOLLOWS_META, true)]
#[case::follows_the_metadata_frozen_last(FOLLOWS_META, false)]
#[tokio::test]
async fn a_change_of_a_shared_snapshot_is_pulled_once(
    #[case] definition: &str,
    #[case] frozen_first: bool,
) {
    let beside = Beside::start(definition, frozen_first).await;
    // past three intervals: neither binding finds the set overdue
    beside.run.advance(200).await;
    for segments in [&beside.frozen, &beside.live] {
        assert_eq!(
            ask(segments, "alice").await,
            (Member, SegmentStatus::Healthy)
        );
    }
    let from = beside.rig.store.set_reads();
    beside.rig.store.put_set(SET, &["alice", "bob"]);
    beside.rig.store.put_version(VERSION, "2");
    beside.rig.store.put_meta(META, announced(2));
    beside.run.advance(50).await;
    assert_eq!(beside.rig.store.set_reads().saturating_sub(from), 1);
    for segments in [&beside.frozen, &beside.live] {
        assert_eq!(ask(segments, "bob").await, (Member, SegmentStatus::Healthy));
    }
    beside.run.end().await;
}

/// A pull that failed is not taken over: the other binding tries it too (semaphore `takeRefresh`).
#[rstest]
#[tokio::test]
async fn a_failed_pull_of_a_set_with_no_version_is_tried_by_each_binding() {
    let beside = Beside::over(Rig::announcing(None), FOLLOWS_META, true).await;
    beside.run.advance(100).await;
    let from = beside.rig.store.set_reads();
    beside.rig.store.set_wrong_type(true);
    beside.run.advance(50).await;
    assert_eq!(beside.rig.store.set_reads().saturating_sub(from), 2);
    for segments in [&beside.frozen, &beside.live] {
        assert_eq!(ask(segments, "alice").await, (Member, SegmentStatus::Stale));
    }
    beside.run.end().await;
}

/// A failed metadata read of one of the two, whichever is polled first, leaves neither stale.
#[rstest]
#[case::of_the_one_polled_first(0)]
#[case::of_the_one_polled_second(1)]
#[tokio::test]
async fn a_failed_metadata_read_of_one_binding_keeps_the_set_fresh(#[case] answered_first: u64) {
    let beside = Beside::start(FOLLOWS_META, true).await;
    beside.run.advance(100).await;
    beside.rig.store.put_set(SET, &["alice", "bob"]);
    beside.rig.store.put_meta(META, announced(2));
    beside.rig.store.fail_meta_watch_after(answered_first);
    beside.run.advance(50).await;
    for segments in [&beside.frozen, &beside.live] {
        assert_eq!(ask(segments, "bob").await, (Member, SegmentStatus::Healthy));
    }
    beside.run.end().await;
}

/// A new content that shares a set in a format that is not read keeps the mark, also when its own metadata read
/// fails: the set is not pulled and both answer by `onError` (semaphore `carryOf`: the holder keeps its source).
#[rstest]
#[tokio::test]
async fn a_new_content_keeps_the_unsupported_mark_of_a_shared_set() {
    let rig = Rig::new();
    rig.store
        .put_meta(META, MetaRead::Unsupported(Some(2), false));
    let (frozen, _) = rig.built(SNAPSHOT).await;
    let want = ask(&frozen, "alice").await;
    rig.store.fail_meta_watch_after(0);
    let (live, failed) = rig.built(&format!("{SNAPSHOT}{OTHER}")).await;
    assert_eq!(failed, 1);
    assert_eq!(rig.store.set_reads(), 0);
    for segments in [&frozen, &live] {
        assert_eq!(ask(segments, "alice").await, want);
    }
}

/// The flag set that follows the file stops listing the segments object: the frozen one keeps the set fresh.
#[rstest]
#[tokio::test]
async fn the_frozen_flag_set_alone_keeps_refreshing_the_shared_set() {
    let beside = Beside::start(SNAPSHOT, true).await;
    beside.run.advance(20).await;
    let frozen = Arc::clone(&beside.frozen);
    beside.rig.publish(&[&frozen]);
    drop(beside.live);
    beside.run.advance(10).await;
    beside.rig.store.put_set(SET, &["alice", "bob"]);
    beside.rig.store.put_version(VERSION, "2");
    beside.run.advance(10).await;
    assert_eq!(ask(&frozen, "bob").await, (Member, SegmentStatus::Healthy));
    assert_eq!(ask(&frozen, "carol").await.0, NotMember);
    beside.run.end().await;
}

/// A binding that is still within the spread of its first poll, joined to a due one, has its store checked in that
/// pass, before it reads (semaphore `poll`: `probe` comes first).
#[rstest]
#[case::lookup(LOOKUP)]
#[case::snapshot(SNAPSHOT)]
#[tokio::test]
async fn a_binding_joined_within_its_first_poll_spread_is_checked_in_that_pass(
    #[case] definition: &str,
) {
    let rig = Rig::new();
    rig.store.script_init([]);
    let frozen = rig.content(definition).await;
    rig.publish(&[&frozen]);
    let run = Run::spread(&rig, Duration::from_secs(3600)).await;
    run.advance(3).await;
    let live = rig.content(&format!("{definition}{OTHER}")).await;
    rig.publish(&[&frozen, &live]);
    let checked = rig.store.init_plans().len();
    let read = rig.version_reads();
    // at most one interval of the frozen one, which the other one is joined to
    for _ in 0..10 {
        if rig.version_reads() > read {
            break;
        }
        run.advance(1).await;
    }
    assert!(rig.version_reads() > read);
    assert_eq!(rig.store.init_plans().len().saturating_sub(checked), 1);
    run.end().await;
}
