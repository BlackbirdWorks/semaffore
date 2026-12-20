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
use semaffore_core::refresh::Places;
use semaffore_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError, Version};
use semaffore_core::state::{Readiness, Registry, Status};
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
}

impl Double {
    fn new(set: &str, flags: &str) -> Arc<Self> {
        let files = BTreeMap::from([
            ("sets/x.yaml".to_owned(), set.to_owned()),
            ("f.yaml".to_owned(), flags.to_owned()),
        ]);
        Arc::new(Self {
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
        assert!(!self.panics.load(Ordering::SeqCst), "the store panicked");
        if self.hang.load(Ordering::SeqCst) {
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
}

impl Rig {
    fn start(doubles: &[Arc<Double>]) -> Self {
        let names: Vec<String> = (0..doubles.len()).map(|i| format!("c{i}")).collect();
        let sources: BTreeMap<String, Arc<dyn Source>> = names
            .iter()
            .zip(doubles)
            .map(|(name, double)| {
                let source: Arc<dyn Source> = Arc::<Double>::clone(double);
                (name.clone(), source)
            })
            .collect();
        let cfg = LoaderConfig {
            set_sources: names
                .iter()
                .map(|name| SetSource {
                    connection: name.clone(),
                    prefix: Some("sets/".to_owned()),
                    key: None,
                })
                .collect(),
            default_set: None,
        };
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
        let loader = Loader::new(cfg, sources, Arc::clone(&registry), Arc::clone(&status))
            .with_place_map(places.map());
        let (stop, stopped) = watch::channel(false);
        let task = tokio::spawn({
            let (schedule, bound, places) = (
                Arc::clone(&schedule),
                Arc::clone(&bound),
                Arc::clone(&places),
            );
            async move {
                run_lanes(
                    loader,
                    PollSettings::default(),
                    (schedule.as_ref(), bound.as_ref()),
                    Spread::new(7),
                    stopped,
                    Some(&*places),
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
        }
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
    a.listed(1).await;
    b.listed(1).await;
    rig.passes(1).await;
    a.panics.store(false, Ordering::SeqCst);
    let registry = Arc::clone(&rig.registry);
    rig.tick_until("the place that panicked is read at its next tick", || {
        registry.load().sets().any(|set| set.name == "x")
    })
    .await;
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
    a.listed(1).await;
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
