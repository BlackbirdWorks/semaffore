//! Every place is polled by a lane of its own (semaphore `polling.lane`): a place that hangs, fails or panics delays no
//! other place, an asked pass wakes the lane of its place only, and what the lanes serve is merged in the order of the
//! configuration, never in the order they end.
//!
//! The sources are in-memory doubles that the test holds, hangs or fails. The schedule and the bound of a pass have
//! waiters that the test ticks: no real time passes and nothing sleeps. A wait on a pass counts what the double saw.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use semaffore_core::loader::{Loader, LoaderConfig, SetSource};
use semaffore_core::poll::{PollSettings, Spread, Waiter, run_lanes};
use semaffore_core::ratelimit::{Elapsed, Monotonic};
use semaffore_core::refresh::{Places, RefreshError};
use semaffore_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use semaffore_core::state::{Readiness, Registry, Status};
use semaffore_core::supervisor::{LaneControl, lane_control};
use semaffore_testhelpers::ManualWaiter;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;

const SET: &str = "name: x\nflags:\n  - key: f.yaml\n";
const ONE: &str = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
const TWO: &str = "one:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\ntwo:\n  variations: {a: 1}\n  defaultRule: {name: d, variation: a}\n";
/// The longest a test waits for something that has to happen: a guard against a hang, never a pause.
const GUARD: Duration = Duration::from_secs(60);

/// A flag source that the test steers.
struct Double {
    files: Mutex<BTreeMap<String, String>>,
    lists: watch::Sender<u64>,
    hang: AtomicBool,
    fail: AtomicBool,
    panics: AtomicBool,
    gated: AtomicBool,
    gate: Semaphore,
    /// The listing parks its thread (a synchronous wait, not a task wait) until the test lets it go.
    block: AtomicBool,
    parked: watch::Sender<u64>,
    let_go: Mutex<std::sync::mpsc::Receiver<()>>,
    go: std::sync::mpsc::Sender<()>,
}

impl Double {
    fn new(set: &str, flags: &str) -> Arc<Self> {
        let files = BTreeMap::from([
            ("sets/x.yaml".to_owned(), set.to_owned()),
            ("f.yaml".to_owned(), flags.to_owned()),
        ]);
        let (go, let_go) = std::sync::mpsc::channel();
        Arc::new(Self {
            block: AtomicBool::new(false),
            parked: watch::channel(0).0,
            let_go: Mutex::new(let_go),
            go,
            files: Mutex::new(files),
            lists: watch::channel(0).0,
            hang: AtomicBool::new(false),
            fail: AtomicBool::new(false),
            panics: AtomicBool::new(false),
            gated: AtomicBool::new(false),
            gate: Semaphore::new(0),
        })
    }

    fn files(&self) -> MutexGuard<'_, BTreeMap<String, String>> {
        self.files.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn put(&self, key: &str, text: &str) {
        self.files().insert(key.to_owned(), text.to_owned());
    }

    fn lists(&self) -> u64 {
        *self.lists.borrow()
    }

    async fn listed(&self, count: u64) {
        let mut seen = self.lists.subscribe();
        let reached = tokio::time::timeout(GUARD, seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the count was not reached");
    }

    async fn steer(&self) -> Result<(), SourceError> {
        let panics = self.panics.load(Ordering::SeqCst);
        if panics {
            self.parked.send_modify(|n| *n = n.saturating_add(1));
        }
        assert!(!panics, "the store panicked");
        if self.block.load(Ordering::SeqCst) {
            self.parked.send_modify(|n| *n = n.saturating_add(1));
            // a thread that is blocked, bounded: the test lets it go
            let _ = self
                .let_go
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .recv_timeout(GUARD);
        }
        if self.hang.load(Ordering::SeqCst) {
            self.parked.send_modify(|n| *n = n.saturating_add(1));
            std::future::pending::<()>().await;
        }
        if self.gated.load(Ordering::SeqCst)
            && let Ok(permit) = self.gate.acquire().await
        {
            permit.forget();
        }
        if self.fail.load(Ordering::SeqCst) {
            return Err(SourceError::Failed("down".to_owned()));
        }
        Ok(())
    }

    async fn parked(&self) {
        let mut seen = self.parked.subscribe();
        let reached = tokio::time::timeout(GUARD, seen.wait_for(|n| *n >= 1))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the listing never blocked its thread");
    }

    async fn parked_at(&self, count: u64) {
        let mut seen = self.parked.subscribe();
        let reached = tokio::time::timeout(GUARD, seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the listing did not park {count} times");
    }

    fn let_go(&self) {
        self.block.store(false, Ordering::SeqCst);
        let _ = self.go.send(());
    }

    fn info(key: &str, text: &str) -> ObjectInfo {
        ObjectInfo {
            key: key.to_owned(),
            version: Version::new(format!("{:x}", text.len())),
            size: None,
            modified: None,
        }
    }
}

impl Source for Double {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        Box::pin(async move {
            // only the listing of the flag set files is a pass of the place; the listing of a flag file is part of it
            if prefix == "sets/" {
                self.lists.send_modify(|n| *n = n.saturating_add(1));
                self.steer().await?;
            }
            let files = self.files();
            Ok(files
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, text)| Self::info(key, text))
                .collect())
        })
    }

    fn read<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async move {
            let text = self
                .files()
                .get(key)
                .cloned()
                .ok_or(SourceError::NotFound)?;
            Ok(Object {
                key: key.to_owned(),
                version: Version::new(format!("{:x}", text.len())),
                body: text.into_bytes(),
            })
        })
    }
}

/// A relay's poll loop over doubles, on waiters the test ticks.
struct Rig {
    registry: Arc<Registry>,
    status: Arc<Status>,
    schedule: Arc<ManualWaiter>,
    bound: Arc<ManualWaiter>,
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
    places: Arc<Places>,
    control: LaneControl,
    doubles: Vec<Arc<Double>>,
}

impl Rig {
    /// A loader for the doubles at `which`, each one a place (connection `c<index>`).
    fn loader(
        doubles: &[Arc<Double>],
        which: &[usize],
        registry: &Arc<Registry>,
        status: &Arc<Status>,
    ) -> Loader {
        let sources: BTreeMap<String, Arc<dyn Source>> = doubles
            .iter()
            .enumerate()
            .map(|(i, double)| {
                let source: Arc<dyn Source> = Arc::<Double>::clone(double);
                (format!("c{i}"), source)
            })
            .collect();
        let cfg = LoaderConfig {
            set_sources: which
                .iter()
                .map(|i| SetSource {
                    connection: format!("c{i}"),
                    prefix: Some("sets/".to_owned()),
                    key: None,
                })
                .collect(),
            default_set: None,
        };
        Loader::new(cfg, sources, Arc::clone(registry), Arc::clone(status))
    }

    fn start(doubles: &[Arc<Double>]) -> Self {
        let which: Vec<usize> = (0..doubles.len()).collect();
        Self::start_with(doubles, &which)
    }

    fn start_with(doubles: &[Arc<Double>], which: &[usize]) -> Self {
        let (registry, status) = (Arc::new(Registry::new()), Arc::new(Status::new()));
        let schedule = Arc::new(ManualWaiter::new());
        let bound = Arc::new(ManualWaiter::new());
        let clock: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
        let waiter: Arc<dyn Waiter> = Arc::<ManualWaiter>::clone(&schedule);
        let places = Arc::new(Places::new(
            doubles.len().saturating_add(1),
            Duration::ZERO,
            &clock,
            &waiter,
        ));
        let loader = Self::loader(doubles, which, &registry, &status).with_place_map(places.map());
        let (stop, stopped) = watch::channel(false);
        let (control, inbox) = lane_control();
        let task = tokio::spawn({
            let (schedule, bound, places) = (
                Arc::<ManualWaiter>::clone(&schedule),
                Arc::<ManualWaiter>::clone(&bound),
                Arc::clone(&places),
            );
            async move {
                let (schedule, bound): (Arc<dyn Waiter>, Arc<dyn Waiter>) = (schedule, bound);
                run_lanes(
                    loader,
                    PollSettings::default(),
                    (schedule, bound),
                    Spread::new(7),
                    stopped,
                    Some(places),
                    Some(inbox),
                )
                .await;
            }
        });
        Self {
            registry,
            status,
            schedule,
            bound,
            stop,
            task,
            places,
            control,
            doubles: doubles.to_vec(),
        }
    }

    /// The places become the doubles at `which`.
    async fn reshape(&self, which: &[usize]) {
        let loader = Self::loader(&self.doubles, which, &self.registry, &self.status)
            .with_place_map(self.places.map());
        let applied = tokio::time::timeout(GUARD, self.control.reshape(loader)).await;
        assert!(matches!(applied, Ok(true)), "the lanes follow the places");
    }

    async fn passes(&self, count: u64) {
        let mut seen = self.status.subscribe();
        let reached = tokio::time::timeout(GUARD, seen.wait_for(|n| *n >= count))
            .await
            .is_ok_and(|waited| waited.is_ok());
        assert!(reached, "the count was not reached");
    }

    fn flags_of_x(&self) -> Option<usize> {
        self.registry
            .load()
            .sets()
            .find(|set| set.name == "x")
            .map(|set| set.flags.len())
    }

    fn serves(&self, name: &str) -> Option<usize> {
        self.registry
            .load()
            .sets()
            .find(|set| set.name == name)
            .map(|set| set.flags.len())
    }

    /// Wait until `done` holds, looking again at each pass that ends.
    async fn until(&self, what: &str, done: impl Fn() -> bool + Send + Sync) {
        let mut seen = self.status.subscribe();
        let reached = tokio::time::timeout(GUARD, async {
            while !done() {
                if seen.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .is_ok();
        assert!(reached && done(), "{what}");
    }

    /// Tick the schedule until `done` holds: a tick releases one lane, whichever waits first.
    async fn tick_until(&self, what: &str, done: impl Fn() -> bool) {
        for _ in 0..60 {
            if done() {
                return;
            }
            let before = self.status.passes();
            self.schedule.tick();
            self.passes(before.saturating_add(1)).await;
        }
        assert!(done(), "{what}");
    }

    async fn stopped(self) {
        self.stop.send_replace(true);
        let joined = tokio::time::timeout(GUARD, self.task).await;
        assert!(
            matches!(joined, Ok(Ok(()))),
            "every lane is joined at the stop"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_hanging_place_does_not_delay_the_others() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\nflags:\n  - key: f.yaml\n", TWO),
    );
    a.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.listed(1).await;
    b.listed(1).await;
    rig.passes(1).await;
    for round in 2..=4 {
        rig.schedule.tick();
        b.listed(round).await;
    }
    assert_eq!(
        a.lists(),
        1,
        "the place that hangs is one attempt, never a pile"
    );
    assert!(b.lists() >= 4, "the other place kept its schedule");
    assert!(
        rig.registry.load().sets().any(|set| set.name == "y"),
        "the flag set of the other place serves while this place was never read"
    );
    assert_eq!(
        rig.status.readiness(),
        Readiness::NotReady("flag-source-unread"),
        "a place never read keeps the relay unready"
    );
    rig.stopped().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_place_leaves_the_others_unaffected() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\nflags:\n  - key: f.yaml\n", ONE),
    );
    a.fail.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    b.listed(1).await;
    rig.passes(2).await;
    b.put("f.yaml", TWO);
    let registry = Arc::clone(&rig.registry);
    rig.tick_until("the change of the healthy place arrives", || {
        registry
            .load()
            .sets()
            .any(|set| set.name == "y" && set.flags.len() == 2)
    })
    .await;
    assert!(a.lists() >= 1);
    rig.stopped().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panic_in_a_place_is_a_failed_pass_and_the_lane_goes_on() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\nflags:\n  - key: f.yaml\n", ONE),
    );
    a.panics.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    rig.passes(1).await;
    a.panics.store(false, Ordering::SeqCst);
    let registry = Arc::clone(&rig.registry);
    rig.tick_until("the place that panicked is read at its next tick", || {
        registry.load().sets().any(|set| set.name == "x")
    })
    .await;
    let count = rig.control.count();
    assert_eq!(
        count.started(),
        2,
        "the panic is caught inside the lane: the lane is not started again"
    );
    assert_eq!(count.live(), 2, "no lane is lost or doubled");
    rig.stopped().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_past_its_bound_is_abandoned_and_the_lane_reads_again() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\nflags:\n  - key: f.yaml\n", ONE),
    );
    a.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    rig.passes(1).await;
    a.hang.store(false, Ordering::SeqCst);
    rig.bound.tick();
    let registry = Arc::clone(&rig.registry);
    rig.tick_until("the abandoned place reads again", || {
        registry.load().sets().any(|set| set.name == "x")
    })
    .await;
    assert!(a.lists() >= 2);
    rig.stopped().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_definition_wins_whichever_place_ends_first() {
    struct Case {
        name: &'static str,
        a_first: bool,
    }
    let cases = [
        Case {
            name: "the first place ends first",
            a_first: true,
        },
        Case {
            name: "the first place ends last",
            a_first: false,
        },
    ];
    for case in cases {
        let (a, b) = (Double::new(SET, ONE), Double::new(SET, TWO));
        for double in [&a, &b] {
            double.gated.store(true, Ordering::SeqCst);
        }
        let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
        a.listed(1).await;
        b.listed(1).await;
        let (first, second) = if case.a_first { (&a, &b) } else { (&b, &a) };
        first.gate.add_permits(1);
        rig.passes(1).await;
        let alone = if case.a_first { 1 } else { 2 };
        assert_eq!(
            rig.flags_of_x(),
            Some(alone),
            "{}: the place that ended serves until the other one ends",
            case.name
        );
        second.gate.add_permits(1);
        rig.passes(2).await;
        assert_eq!(
            rig.flags_of_x(),
            Some(1),
            "{}: the first place in the configuration wins",
            case.name
        );
        rig.stopped().await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_asked_pass_wakes_its_own_place_only_and_starves_nobody() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\nflags:\n  - key: f.yaml\n", ONE),
    );
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.listed(1).await;
    b.listed(1).await;
    rig.passes(2).await;
    let gate = rig.places.get(0).unwrap().clone();
    for asked in 1..=3 {
        tokio::time::timeout(GUARD, gate.refresh())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(a.lists(), 1 + asked, "each ask is one pass of its place");
        assert_eq!(b.lists(), 1, "the other place is not touched by the asks");
    }
    let (da, db) = (Arc::clone(&a), Arc::clone(&b));
    rig.tick_until("both places read at their schedule", || {
        da.lists() >= 5 && db.lists() >= 2
    })
    .await;
    rig.stopped().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_joins_every_lane_while_one_place_hangs() {
    let (a, b) = (
        Double::new(SET, ONE),
        Double::new("name: y\nflags:\n  - key: f.yaml\n", ONE),
    );
    a.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.listed(1).await;
    b.listed(1).await;
    rig.stopped().await;
}

const Y_SET: &str = "name: y\nflags:\n  - key: f.yaml\n";
const Z_SET: &str = "name: z\nflags:\n  - key: f.yaml\n";

/// A lane whose source blocks its thread holds no other lane (the lanes are tasks on all the workers).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lane_that_blocks_its_thread_does_not_stop_another_lane() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, TWO));
    a.block.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    for round in 2..=4 {
        rig.schedule.tick();
        b.listed(round).await;
    }
    assert_eq!(a.lists(), 1, "the blocked lane is still in its first pass");
    assert_eq!(rig.serves("y"), Some(2), "the other lane serves");
    a.let_go();
    rig.stopped().await;
}

/// The stop reaches a lane that cannot see it: after the bound the lane is aborted, after a second bound it is left
/// behind and `run_lanes` returns (a blocked thread cannot be stopped, and must not hold the shutdown).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_returns_when_a_lane_is_stuck_on_a_blocked_thread() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
    a.block.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    rig.stop.send_replace(true);
    // ticks are not lost: the waits of the stop (the bound, then the second bound) take them whenever they ask
    let returned = tokio::time::timeout(GUARD, async {
        while !rig.task.is_finished() {
            rig.bound.tick();
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(returned.is_ok(), "run_lanes returns with the lane stuck");
    assert!(
        rig.control.count().live() >= 1,
        "the lane that did not stop is counted"
    );
    a.let_go();
}

/// The lane that was aborted ends once its thread is free, within the first bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_joins_a_lane_whose_thread_is_freed_after_the_stop() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
    a.block.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.parked().await;
    b.listed(1).await;
    rig.stop.send_replace(true);
    a.let_go();
    let joined = tokio::time::timeout(GUARD, rig.task).await;
    assert!(matches!(joined, Ok(Ok(()))), "run_lanes returns");
}

/// Go `TestSource_Run_ARetiredLanesLateAnswerIsDropped`: the lane of a removed place is stopped and joined, and
/// what it was reading never reaches the flag sets.
#[tokio::test(flavor = "multi_thread")]
async fn a_retired_lanes_late_answer_is_dropped() {
    let (a, b) = (Double::new(SET, ONE), Double::new(SET, TWO));
    a.gated.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.listed(1).await;
    rig.passes(1).await;
    rig.reshape(&[1]).await;
    assert_eq!(
        rig.control.count().live(),
        1,
        "the lane of the removed place is joined"
    );
    a.gate.add_permits(1);
    b.put("f.yaml", ONE);
    rig.tick_until("the place that stays reads its change", || {
        rig.serves("x") == Some(1)
    })
    .await;
    assert_eq!(a.lists(), 1, "the removed place is never read again");
    rig.stopped().await;
}

/// Go `TestSource_Run_ASourceRemovedAndAddedHasOnePass`.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_removed_and_added_has_one_pass() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
    a.hang.store(true, Ordering::SeqCst);
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    a.listed(1).await;
    rig.reshape(&[1]).await;
    assert_eq!(
        rig.control.count().live(),
        1,
        "the request of the removed source is gone"
    );
    a.hang.store(true, Ordering::SeqCst);
    rig.reshape(&[0, 1]).await;
    a.listed(2).await;
    assert_eq!(rig.control.count().live(), 2);
    assert_eq!(a.lists(), 2, "one request for the source at a time");
    rig.stopped().await;
}

/// Go `TestSource_Run_ChangingSourcesKeepsAFlagSet`.
#[tokio::test(flavor = "multi_thread")]
async fn changing_sources_keeps_a_flag_set() {
    struct Case {
        name: &'static str,
        initial: &'static [usize],
        next: &'static [usize],
        want: usize,
    }
    let cases = [
        Case {
            name: "the owner is removed: the other source takes the file",
            initial: &[0, 1],
            next: &[1],
            want: 2,
        },
        Case {
            name: "an earlier source that holds the file is added: it takes the file",
            initial: &[1],
            next: &[0, 1],
            want: 1,
        },
        Case {
            name: "a source that does not own the file is removed: nothing changes",
            initial: &[0, 1],
            next: &[0],
            want: 1,
        },
    ];
    for case in cases {
        let doubles = [Double::new(SET, ONE), Double::new(SET, TWO)];
        let rig = Rig::start_with(&doubles, case.initial);
        rig.passes(u64::try_from(case.initial.len()).unwrap()).await;
        rig.reshape(case.next).await;
        rig.until(case.name, || rig.serves("x") == Some(case.want))
            .await;
        rig.stopped().await;
    }
}

/// Go `TestSource_Run_ASwapOfTheOrderNeverBringsAStaleState`: the order of two places that hold the same flag set is
/// swapped; the new first place wins at once and stays.
#[tokio::test(flavor = "multi_thread")]
async fn a_swap_of_the_order_never_brings_a_stale_state() {
    let (a, b) = (Double::new(SET, ONE), Double::new(SET, TWO));
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    rig.passes(2).await;
    assert_eq!(rig.serves("x"), Some(1));
    rig.reshape(&[1, 0]).await;
    assert_eq!(rig.serves("x"), Some(2), "the new first place wins");
    rig.until("the lanes that stay look again", || {
        a.lists() >= 2 && b.lists() >= 2
    })
    .await;
    assert_eq!(
        rig.serves("x"),
        Some(2),
        "no older answer takes the flag set back"
    );
    rig.stopped().await;
}

/// The reload: lanes of removed places stop and are joined, lanes of new places start, lanes of places that stay keep
/// their task and state and look again at once (Go `laneSet.follow`: `started.lane.wake()`).
#[tokio::test(flavor = "multi_thread")]
async fn a_reload_follows_the_places_and_keeps_the_lanes_that_stay() {
    let (a, b, c) = (
        Double::new(SET, ONE),
        Double::new(Y_SET, ONE),
        Double::new(Z_SET, TWO),
    );
    let rig = Rig::start_with(&[Arc::clone(&a), Arc::clone(&b), Arc::clone(&c)], &[0, 1]);
    let count = rig.control.count();
    rig.passes(2).await;
    assert_eq!((count.started(), count.live()), (2, 2));
    assert_eq!(rig.serves("y"), Some(1));
    rig.reshape(&[0, 2]).await;
    assert_eq!(count.live(), 2, "one lane joined, one started");
    assert_eq!(
        count.started(),
        3,
        "the lane of the place that stays was not started again"
    );
    assert_eq!(
        rig.serves("y"),
        None,
        "the flag sets of a removed place are gone at once"
    );
    a.listed(2).await;
    c.listed(1).await;
    rig.until("the new place serves", || rig.serves("z") == Some(2))
        .await;
    assert_eq!(b.lists(), 1, "the removed place is not read again");
    rig.stopped().await;
}

/// Go `TestSource_Run_AFailedListingRemovesNothing`: a place that fails after it served keeps serving.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_listing_removes_nothing() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    rig.passes(2).await;
    a.fail.store(true, Ordering::SeqCst);
    let before = a.lists();
    rig.tick_until("the place was read again and failed", || a.lists() > before)
        .await;
    rig.until("the failed pass ended", || rig.status.passes() >= 3)
        .await;
    assert_eq!(rig.serves("x"), Some(1), "the flag set stays");
    assert_eq!(rig.serves("y"), Some(1));
    rig.stopped().await;
}

/// The stop reaches the gates: a call that waits for a pass ends with `Stopped`.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_ends_the_gates_of_the_places() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    rig.passes(2).await;
    let gate = rig.places.get(0).unwrap().clone();
    let places = Arc::clone(&rig.places);
    rig.stopped().await;
    assert_eq!(gate.refresh().await, Err(RefreshError::Stopped));
    assert_eq!(places.refresh(&[]).await, Err(RefreshError::Stopped));
}

/// A lane that waits for its interval ends at the stop, with no tick of the schedule.
#[tokio::test(flavor = "multi_thread")]
async fn a_stop_ends_the_wait_of_the_interval() {
    let (a, b) = (Double::new(SET, ONE), Double::new(Y_SET, ONE));
    let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
    rig.passes(2).await;
    let waits = rig.schedule.waits();
    while rig.schedule.waits() < waits.max(2) {
        tokio::task::yield_now().await;
    }
    rig.stopped().await;
    assert_eq!((a.lists(), b.lists()), (1, 1), "no pass after the stop");
}

/// A flag set name and an API key belong to the first place that defines them, whichever lane ends first.
#[tokio::test(flavor = "multi_thread")]
async fn flag_set_ownership_across_places_follows_the_order() {
    struct Case {
        name: &'static str,
        a_first: bool,
    }
    let cases = [
        Case {
            name: "the first place ends first",
            a_first: true,
        },
        Case {
            name: "the first place ends last",
            a_first: false,
        },
    ];
    for case in cases {
        let a = Double::new("name: x\napiKeys: [KEY1]\nflags:\n  - key: f.yaml\n", ONE);
        let b = Double::new("name: y\napiKeys: [KEY1]\nflags:\n  - key: f.yaml\n", TWO);
        for double in [&a, &b] {
            double.gated.store(true, Ordering::SeqCst);
        }
        let rig = Rig::start(&[Arc::clone(&a), Arc::clone(&b)]);
        a.listed(1).await;
        b.listed(1).await;
        let (first, second) = if case.a_first { (&a, &b) } else { (&b, &a) };
        first.gate.add_permits(1);
        rig.passes(1).await;
        let owner = if case.a_first { "x" } else { "y" };
        let name = |key: &str| rig.registry.load().resolve(key).map(|set| set.name.clone());
        assert_eq!(name("KEY1").as_deref(), Some(owner), "{}", case.name);
        second.gate.add_permits(1);
        rig.passes(2).await;
        assert_eq!(
            name("KEY1").as_deref(),
            Some("x"),
            "{}: the key belongs to the first place in the configuration",
            case.name
        );
        assert_eq!(
            rig.serves("y"),
            None,
            "{}: the second flag set has no key left",
            case.name
        );
        rig.stopped().await;
    }
}

/// Go `TestSource_Run_APassThatPanicsEndsFailed` and `guardedPass`: a lane whose pass panicked is still the same lane
/// with the state it held, so what it served stays served and its next pass builds on it.
#[tokio::test(flavor = "multi_thread")]
async fn a_lane_that_panicked_still_serves_what_it_served() {
    struct Case {
        name: &'static str,
        fail_next: bool,
        change: bool,
        want: usize,
    }
    let cases = [
        Case {
            name: "panic, then a failing pass: the flags stay served",
            fail_next: true,
            change: false,
            want: 1,
        },
        Case {
            name: "panic, then a good pass: the new flags are served",
            fail_next: false,
            change: true,
            want: 2,
        },
        Case {
            name: "panic, then a good pass with no change: the flags stay",
            fail_next: false,
            change: false,
            want: 1,
        },
    ];
    for case in cases {
        let a = Double::new(SET, ONE);
        let rig = Rig::start(&[Arc::clone(&a)]);
        rig.passes(1).await;
        assert_eq!(rig.flags_of_x(), Some(1), "{}: served first", case.name);
        a.panics.store(true, Ordering::SeqCst);
        rig.schedule.tick();
        a.parked_at(1).await;
        a.panics.store(false, Ordering::SeqCst);
        a.fail.store(case.fail_next, Ordering::SeqCst);
        if case.change {
            a.put("f.yaml", TWO);
        }
        let before = rig.status.passes();
        rig.schedule.tick();
        rig.passes(before.saturating_add(1)).await;
        assert_eq!(rig.flags_of_x(), Some(case.want), "{}", case.name);
        assert!(
            matches!(rig.status.readiness(), Readiness::Ready(_)),
            "{}: the relay stays ready",
            case.name
        );
        rig.stopped().await;
    }
}

/// A lane that panics on every pass keeps what it served and backs off more each time: no hot spin.
#[tokio::test(flavor = "multi_thread")]
async fn a_lane_that_panics_on_every_pass_backs_off_and_keeps_serving() {
    let a = Double::new(SET, ONE);
    let rig = Rig::start(&[Arc::clone(&a)]);
    rig.passes(1).await;
    a.panics.store(true, Ordering::SeqCst);
    for round in 1..=4 {
        rig.schedule.tick();
        a.parked_at(round).await;
    }
    let reached = tokio::time::timeout(GUARD, async {
        while rig.schedule.waits() < 5 {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(reached.is_ok(), "the lane waits after the last panic");
    assert_eq!(a.lists(), 5, "one pass for each tick, none on its own");
    let delays = rig.schedule.delays();
    assert!(
        delays.get(3) > delays.get(1),
        "the wait grows with the failures: {delays:?}"
    );
    assert_eq!(rig.flags_of_x(), Some(1), "the flags stay served");
    rig.stopped().await;
}

/// Go `flagdata.Consumer`: with no place to wait for, the first pull is complete at once and nothing is served.
#[tokio::test(flavor = "multi_thread")]
async fn a_configuration_with_no_place_is_ready_at_once() {
    let rig = Rig::start_with(&[Double::new(SET, ONE)], &[]);
    rig.passes(1).await;
    assert!(matches!(rig.status.readiness(), Readiness::Ready(_)));
    assert_eq!(rig.serves("x"), None, "nothing is served");
    rig.stopped().await;
}

/// The names are decided first over every place, then the keys: a duplicate name that loses does not take a key.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_of_a_losing_duplicate_name_goes_to_the_next_flag_set() {
    struct Case {
        name: &'static str,
        a_first: bool,
        a_fails: bool,
    }
    let cases = [
        Case {
            name: "the first place ends first",
            a_first: true,
            a_fails: false,
        },
        Case {
            name: "the first place ends last",
            a_first: false,
            a_fails: false,
        },
        Case {
            name: "the first place fails: its definition never wins",
            a_first: false,
            a_fails: true,
        },
    ];
    for case in cases {
        let a = Double::new("name: x\nflags:\n  - key: f.yaml\n", ONE);
        let b = Double::new("name: x\napiKeys: [KEY1]\nflags:\n  - key: f.yaml\n", TWO);
        b.put(
            "sets/y.yaml",
            "name: y\napiKeys: [KEY1]\nflags:\n  - key: f.yaml\n",
        );
        let rig_doubles = [Arc::clone(&a), Arc::clone(&b)];
        let name =
            |rig: &Rig, key: &str| rig.registry.load().resolve(key).map(|set| set.name.clone());
        if case.a_fails {
            a.fail.store(true, Ordering::SeqCst);
            let rig = Rig::start(&rig_doubles);
            rig.passes(2).await;
            assert_eq!(rig.serves("x"), Some(2), "{}", case.name);
            assert_eq!(
                name(&rig, "KEY1").as_deref(),
                Some("x"),
                "{}: the only definition of x takes the key first",
                case.name
            );
            assert_eq!(rig.serves("y"), None, "{}", case.name);
            rig.stopped().await;
            continue;
        }
        for double in [&a, &b] {
            double.gated.store(true, Ordering::SeqCst);
        }
        let rig = Rig::start(&rig_doubles);
        a.listed(1).await;
        b.listed(1).await;
        let (first, second) = if case.a_first { (&a, &b) } else { (&b, &a) };
        first.gate.add_permits(1);
        rig.passes(1).await;
        second.gate.add_permits(1);
        rig.passes(2).await;
        assert_eq!(rig.serves("x"), Some(1), "{}: the first x wins", case.name);
        assert_eq!(
            name(&rig, "KEY1").as_deref(),
            Some("y"),
            "{}: the key goes to y, the losing x took none",
            case.name
        );
        rig.stopped().await;
    }
}
