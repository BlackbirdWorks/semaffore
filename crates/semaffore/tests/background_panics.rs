//! A background task whose port panics once does its next round. Waits are injected, nothing sleeps.
#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use semaffore_core::loader::{Loader, LoaderConfig, ReloadedPlaces, SetSource};
use semaffore_core::poll::{
    MetaWatch, PollSettings, Schedule, Spread, Waiter, run_holder_traced, run_lanes, run_meta_watch,
};
use semaffore_core::segments::{CallBound, ConnStates, SegmentSetup, Store, Ticker};
use semaffore_core::source::{BoxFuture, Object, ObjectInfo, Source, SourceError};
use semaffore_core::state::{Registry, SegmentsHandle, Snapshot, Status};
use semaffore_core::supervisor::JOIN_BOUND;
use semaffore_eval::Queries;
use semaffore_testhelpers::{ManualWaiter, MemoryStore, scaled};
use tokio::sync::watch;

/// The longest a test waits for something that has to happen: a guard against a hang, never a pause.
const GUARD: Duration = Duration::from_secs(20);

/// Yields until `done` holds, under a guard against a hang.
async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let reached = tokio::time::timeout(scaled(Duration::from_secs(20)), async {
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
        prefix: Some("sets/".to_owned()),
        key: None,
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
    assert!(tokio::time::timeout(scaled(GUARD), lanes).await.is_ok());
}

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
    assert!(tokio::time::timeout(scaled(GUARD), lanes).await.is_ok());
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
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let setup = SegmentSetup {
        call: CallBound::default(),
        states: ConnStates::default(),
        stores: BTreeMap::from([("a".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock,
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let file = semaffore_testhelpers::segments_file(
        "segments:\n  - {name: sa, connection: a, mode: snapshot}\n",
    );
    let document = semaffore_testhelpers::segments_document(&file).unwrap();
    let handle = SegmentsHandle(Arc::new(setup.build(&document.segments)));
    let set = semaffore_testhelpers::flag_set(
        "set".to_owned(),
        Vec::new(),
        (BTreeMap::new(), Queries::default()),
        "v".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
    .with_segments(BTreeMap::new(), Some(handle));
    let registry = Arc::new(Registry::new());
    registry.store(Snapshot::new(vec![set]));
    registry
}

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
