//! A background task whose port panics once does its next round. Waits are injected, nothing sleeps.
#![cfg(test)]

use semaffore_testhelpers::snapshot_of;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{
    BoxFuture, CallBound, ConnStates, Elapsed, JOIN_BOUND, Loader, LoaderConfig, MetaWatch,
    Monotonic, Object, ObjectInfo, Places, PollSettings, RefreshError, Registry, ReloadedPlaces,
    Schedule, SegmentSetup, SegmentsHandle, SetSource, Source, SourceError, Spread, Status, Store,
    Ticker, Waiter, run_holder_traced, run_lanes, run_meta_watch,
};
use semaffore_eval::{Clock, Queries};
use semaffore_testhelpers::{ManualWaiter, MemoryStore, capture_logs, test_timeout};
use tokio::sync::watch;

/// Yields until `done` holds, under a guard against a hang.
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let reached = tokio::time::timeout(test_timeout(), async {
        while !done() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(reached.is_ok(), "{what}");
}

/// A source with no flag set file, that counts its listings.
#[derive(Default)]
struct Counted(AtomicU64);

impl Source for Counted {
    fn list<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Vec<ObjectInfo>, SourceError>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(Vec::new()) })
    }

    fn read<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Object, SourceError>> {
        Box::pin(async { Err(SourceError::NotFound) })
    }
}

/// The schedule waiter: its first wait panics, the next ones are ticked by the test.
#[derive(Default)]
struct PanicsFirst {
    armed: AtomicBool,
    inner: ManualWaiter,
}

impl Waiter for PanicsFirst {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        assert!(
            self.armed.swap(true, Ordering::SeqCst),
            "the waiter double panics once"
        );
        self.inner.wait(delay)
    }
}

/// The bound waiter: the first wait for a join panics, a retry delay ends at once, a bound never falls.
#[derive(Default)]
struct PanicsAtJoin(AtomicBool);

impl Waiter for PanicsAtJoin {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        if delay == JOIN_BOUND {
            assert!(
                self.0.swap(true, Ordering::SeqCst),
                "the waiter double panics once"
            );
        } else if delay == Duration::from_secs(1) {
            return Box::pin(async {});
        }
        Box::pin(std::future::pending())
    }
}

fn place(connection: &str) -> SetSource {
    SetSource {
        connection: connection.to_owned(),
        prefix: "sets/".to_owned(),
    }
}

fn loader(sources: &[(&str, &Arc<Counted>)]) -> Loader {
    let config = LoaderConfig {
        unusable: BTreeMap::default(),
        set_sources: vec![place("a")],
        default_set: None,
    };
    let sources = sources
        .iter()
        .map(|(name, source)| {
            let source: Arc<dyn Source> = Arc::<Counted>::clone(source);
            ((*name).to_owned(), source)
        })
        .collect();
    Loader::new(
        config,
        sources,
        Arc::new(Registry::new()),
        Arc::new(Status::new()),
    )
}

#[rstest]
#[tokio::test]
async fn a_lane_reads_again_after_a_panic_outside_a_pass() {
    let source = Arc::new(Counted::default());
    let schedule = Arc::new(PanicsFirst::default());
    let (stop, stopped) = watch::channel(false);
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
        Arc::<PanicsFirst>::clone(&schedule),
        Arc::new(ManualWaiter::new()),
    );
    let lanes = tokio::spawn(run_lanes(
        loader(&[("a", &source)]),
        Schedule {
            settings: PollSettings::default(),
            waits,
            spread: Spread::new(7),
        },
        stopped,
        None,
        None,
    ));
    // the pause after the panic
    until("the lane pauses", || schedule.inner.waits() >= 1).await;
    schedule.inner.tick();
    until("the lane reads again", || {
        source.0.load(Ordering::SeqCst) >= 2
    })
    .await;
    stop.send_replace(true);
    assert!(matches!(
        tokio::time::timeout(test_timeout(), lanes).await,
        Ok(Ok(()))
    ));
}

#[rstest]
#[tokio::test]
async fn the_supervisor_follows_again_after_a_panic() {
    let (a, b) = (Arc::new(Counted::default()), Arc::new(Counted::default()));
    let (places, changed) = watch::channel(ReloadedPlaces::default());
    let (stop, stopped) = watch::channel(false);
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
        Arc::new(ManualWaiter::new()),
        Arc::new(PanicsAtJoin::default()),
    );
    let lanes = tokio::spawn(run_lanes(
        loader(&[("a", &a), ("b", &b)]).with_reload(changed),
        Schedule {
            settings: PollSettings::default(),
            waits,
            spread: Spread::new(7),
        },
        stopped,
        None,
        None,
    ));
    until("the first place is read", || {
        a.0.load(Ordering::SeqCst) >= 1
    })
    .await;
    places.send_replace(ReloadedPlaces {
        set_sources: vec![place("b")],
        default_set: None,
    });
    until("the new place is read", || b.0.load(Ordering::SeqCst) >= 1).await;
    stop.send_replace(true);
    assert!(matches!(
        tokio::time::timeout(test_timeout(), lanes).await,
        Ok(Ok(()))
    ));
}

/// A segment clock that panics at the next look once it is armed.
#[derive(Default)]
struct PanicTicker(AtomicBool);

impl Ticker for PanicTicker {
    fn elapsed(&self) -> Duration {
        assert!(
            !self.0.swap(false, Ordering::SeqCst),
            "the clock double panics once"
        );
        Duration::ZERO
    }
}

/// One flag set with one snapshot segment of the connection `a`.
fn segmented(clock: Arc<dyn Ticker>) -> Arc<Registry> {
    segmented_sets(&[("set", clock)])
}

/// Flag sets with one snapshot segment of the connection `a` each, on their own clocks.
fn segmented_sets(sets: &[(&str, Arc<dyn Ticker>)]) -> Arc<Registry> {
    let sets = sets
        .iter()
        .map(|(name, clock)| segmented_set(name, Arc::clone(clock)))
        .collect();
    let registry = Arc::new(Registry::new());
    registry.store(snapshot_of(sets));
    registry
}

fn segmented_set(name: &str, clock: Arc<dyn Ticker>) -> semaffore_core::FlagSetState {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let setup = SegmentSetup {
        call: CallBound::default(),
        states: ConnStates::default(),
        stores: BTreeMap::from([("a".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock,
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let file = semaffore_testhelpers::segments_file(
        "segments:\n  - {name: sa, connection: a, mode: snapshot}\n",
    );
    let document = semaffore_testhelpers::segments_document(&file).unwrap();
    let handle = SegmentsHandle(Arc::new(setup.build(&document.segments)));
    semaffore_testhelpers::flag_set(
        name.to_owned(),
        Vec::new(),
        (BTreeMap::new(), Queries::default()),
        "v".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
    .with_segments(BTreeMap::new(), Some(handle))
}

#[rstest]
#[tokio::test]
async fn the_holder_looks_again_after_a_panic() {
    let clock = Arc::new(PanicTicker::default());
    let registry = segmented(Arc::<PanicTicker>::clone(&clock));
    clock.0.store(true, Ordering::SeqCst);
    let waiter = Arc::new(ManualWaiter::new());
    let (stop, stopped) = watch::channel(false);
    let held = Arc::clone(&waiter);
    let task = tokio::spawn(async move {
        run_holder_traced(registry, held.as_ref(), stopped, None).await;
    });
    until("the holder waits", || waiter.waits() >= 1).await;
    waiter.tick();
    until("the holder does its next round", || waiter.waits() >= 2).await;
    assert!(!task.is_finished());
    stop.send_replace(true);
    assert!(task.await.is_ok());
}

#[rstest]
#[tokio::test]
async fn the_watcher_starts_a_pass_again_after_a_panic() {
    let registry = segmented(Arc::new(PanicTicker::default()));
    let waiter = Arc::new(ManualWaiter::new());
    let passes = Arc::new(AtomicU64::new(0));
    let (stop, stopped) = watch::channel(false);
    let seen = Arc::clone(&passes);
    let hook = Arc::new(move |starts: bool| {
        if starts {
            assert!(
                seen.fetch_add(1, Ordering::SeqCst) != 0,
                "the hook double panics once"
            );
        }
    });
    let ticked = Arc::clone(&waiter);
    let task = tokio::spawn(async move {
        run_meta_watch(
            MetaWatch {
                connection: "a".to_owned(),
                registry,
                on_pass: hook,
                tracer: None,
            },
            ticked.as_ref(),
            |_| Duration::ZERO,
            stopped,
        )
        .await;
    });
    until("the second pass starts", || {
        if waiter.waits() > 0 {
            waiter.tick();
        }
        passes.load(Ordering::SeqCst) >= 2 || task.is_finished()
    })
    .await;
    assert!(!task.is_finished(), "the watcher goes on");
    stop.send_replace(true);
    assert!(task.await.is_ok());
}

/// The bound waiter: the bound of the first pass panics when armed, no bound ever falls.
#[derive(Default)]
struct PanicsAtBound(AtomicBool);

impl Waiter for PanicsAtBound {
    fn wait(&self, delay: Duration) -> BoxFuture<'_, ()> {
        assert!(
            delay != PollSettings::default().pass_timeout()
                || !self.0.swap(false, Ordering::SeqCst),
            "the waiter double panics once"
        );
        Box::pin(std::future::pending())
    }
}

/// Once armed with a number, panics at that reading from there and at no other.
#[derive(Default)]
struct PanicClock(AtomicU64);

impl Clock for PanicClock {
    fn now(&self) -> jiff::Timestamp {
        let left = self
            .0
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        assert!(left != Ok(1), "the clock double panics once");
        jiff::Timestamp::UNIX_EPOCH
    }
}

/// The lane of one place with the gate of its checks, and the waiters the test drives.
struct Checked {
    source: Arc<Counted>,
    schedule: Arc<ManualWaiter>,
    places: Arc<Places>,
    stop: watch::Sender<bool>,
    lanes: tokio::task::JoinHandle<()>,
}

impl Checked {
    fn start(bound: Arc<dyn Waiter>, clock: Arc<PanicClock>) -> Self {
        let source = Arc::new(Counted::default());
        let schedule = Arc::new(ManualWaiter::new());
        let elapsed: Arc<dyn Elapsed> = Arc::new(Monotonic::start());
        let never: Arc<dyn Waiter> = Arc::new(ManualWaiter::new());
        let places = Arc::new(Places::new(1, Duration::ZERO, &elapsed, &never));
        let (stop, stopped) = watch::channel(false);
        let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) =
            (Arc::<ManualWaiter>::clone(&schedule), bound);
        let lanes = tokio::spawn(run_lanes(
            loader(&[("a", &source)]).with_clock(clock),
            Schedule {
                settings: PollSettings::default(),
                waits,
                spread: Spread::new(7),
            },
            stopped,
            Some(Arc::clone(&places)),
            None,
        ));
        Self {
            source,
            schedule,
            places,
            stop,
            lanes,
        }
    }

    /// Ask for a check and give its answer; `None` when the passes it got do not answer it.
    async fn check(&self) -> Option<Result<(), RefreshError>> {
        let places = Arc::clone(&self.places);
        let waits = self.schedule.waits();
        let call = tokio::spawn(async move { places.refresh_for(&[], None).await });
        until("the asked pass ends", || self.schedule.waits() > waits).await;
        for _ in 0..1000 {
            tokio::task::yield_now().await;
        }
        if !call.is_finished() {
            return None;
        }
        call.await.ok()
    }

    async fn end(self) {
        self.stop.send_replace(true);
        assert!(matches!(
            tokio::time::timeout(test_timeout(), self.lanes).await,
            Ok(Ok(()))
        ));
    }
}

#[rstest]
#[tokio::test]
async fn a_check_after_a_restart_is_answered_by_one_pass() {
    let bound = Arc::new(PanicsAtBound(AtomicBool::new(true)));
    let lane = Checked::start(bound, Arc::default());
    until("the lane pauses", || lane.schedule.waits() >= 1).await;
    lane.schedule.tick();
    until("the lane reads again", || lane.schedule.waits() >= 2).await;
    let answer = lane.check().await;
    assert_eq!(
        (answer, lane.source.0.load(Ordering::SeqCst)),
        (Some(Ok(())), 2)
    );
    lane.end().await;
}

#[rstest]
#[tokio::test]
async fn a_check_whose_publication_panics_fails() {
    let log = capture_logs();
    let clock = Arc::new(PanicClock::default());
    let lane = Checked::start(Arc::new(PanicsAtBound::default()), Arc::clone(&clock));
    until("the first place is read", || lane.schedule.waits() >= 1).await;
    // the pass reads the clock once, then the publication does
    clock.0.store(2, Ordering::SeqCst);
    assert_eq!(
        (
            lane.check().await,
            log.lines_with("background task panicked")
        ),
        (Some(Err(RefreshError::Pass)), 1)
    );
    assert_eq!(lane.check().await, Some(Ok(())), "the next pass publishes");
    lane.end().await;
}

/// Counts the looks a set takes at its clock; panics at each one while armed.
#[derive(Default)]
struct LookTicker {
    looks: AtomicU64,
    panics: AtomicBool,
}

impl Ticker for LookTicker {
    fn elapsed(&self) -> Duration {
        self.looks.fetch_add(1, Ordering::SeqCst);
        assert!(
            !self.panics.load(Ordering::SeqCst),
            "the clock double panics"
        );
        Duration::ZERO
    }
}

#[rstest]
#[tokio::test]
async fn a_set_that_panics_every_round_does_not_stop_the_sets_after_it() {
    let log = capture_logs();
    let (bad, good) = (
        Arc::new(LookTicker::default()),
        Arc::new(LookTicker::default()),
    );
    let registry = segmented_sets(&[
        ("a", Arc::<LookTicker>::clone(&bad)),
        ("b", Arc::<LookTicker>::clone(&good)),
    ]);
    bad.panics.store(true, Ordering::SeqCst);
    let (bad_before, good_before) = (
        bad.looks.load(Ordering::SeqCst),
        good.looks.load(Ordering::SeqCst),
    );
    let waiter = Arc::new(ManualWaiter::new());
    let (stop, stopped) = watch::channel(false);
    let held = Arc::clone(&waiter);
    let task = tokio::spawn(async move {
        run_holder_traced(registry, held.as_ref(), stopped, None).await;
    });
    for round in 1..=3 {
        until("the holder waits", || waiter.waits() >= round).await;
        waiter.tick();
    }
    until("the holder waits", || waiter.waits() >= 4).await;
    assert_eq!(
        (
            good.looks
                .load(Ordering::SeqCst)
                .saturating_sub(good_before),
            bad.looks.load(Ordering::SeqCst).saturating_sub(bad_before),
            log.lines_with("background task panicked"),
        ),
        (4, 1, 1),
        "the set after is read each round; the one that panicked is left alone for a while"
    );
    stop.send_replace(true);
    assert!(task.await.is_ok());
}

/// A panic of the join at the stop is told and the loop still ends as one that was stopped.
#[rstest]
#[tokio::test]
async fn a_panic_of_the_join_at_the_stop_does_not_unwind_the_poll_loop() {
    let log = capture_logs();
    let source = Arc::new(Counted::default());
    let (stop, stopped) = watch::channel(false);
    let waits: (Arc<dyn Waiter>, Arc<dyn Waiter>) = (
        Arc::new(ManualWaiter::new()),
        Arc::new(PanicsAtJoin::default()),
    );
    let lanes = tokio::spawn(run_lanes(
        loader(&[("a", &source)]),
        Schedule {
            settings: PollSettings::default(),
            waits,
            spread: Spread::new(7),
        },
        stopped,
        None,
        None,
    ));
    until("the lane reads", || source.0.load(Ordering::SeqCst) >= 1).await;
    stop.send_replace(true);
    assert!(matches!(
        tokio::time::timeout(test_timeout(), lanes).await,
        Ok(Ok(()))
    ));
    assert_eq!(log.lines_with("background task panicked"), 1);
}
