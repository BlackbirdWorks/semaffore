//! `run_holder_traced` and `run_meta_watch`: the loops that read the segments of the served flag sets.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{
    Attr, Component, ConnStates, Registry, SegmentSetup, Segments, SegmentsHandle, ServerStart,
    Span, SpanEnd, Store, Trace, Tracer,
};
use semaffore_eval::Queries;
use semaffore_segments::MetaWatch;
use semaffore_testhelpers::{
    ManualWaiter, MemoryStore, Passes, segment_setup, segments_document, segments_file,
    snapshot_of, test_timeout, wait_until,
};
use tokio::sync::watch;

/// Every background span that was started, as its component and operation.
#[derive(Default)]
struct Started(Arc<Mutex<Vec<(Component, String)>>>);

struct Silent;

impl Tracer for Started {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _: &str) -> bool {
        false
    }

    fn server(&self, _: &ServerStart<'_>) -> Box<dyn Span> {
        Box::new(Silent)
    }

    fn background(&self, component: Component, operation: &str) -> Box<dyn Span> {
        self.0
            .lock()
            .unwrap()
            .push((component, operation.to_owned()));
        Box::new(Silent)
    }
}

impl Span for Silent {
    fn finish(&mut self, _: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::off()
    }

    fn set(&mut self, _: &'static str, _: Attr) {}

    fn fail(&mut self, _: &str) {}

    fn ok(&mut self) {}
}

/// A registry that serves one flag set for each of `connections`, with one lookup segment on it that no lookup has
/// reached: its held set is due.
fn serving(connections: &[&str]) -> Arc<Registry> {
    let sets = connections
        .iter()
        .enumerate()
        .map(|(at, connection)| {
            let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
            let setup = SegmentSetup {
                states: ConnStates::default(),
                stores: BTreeMap::from([((*connection).to_owned(), store)]),
                ..segment_setup()
            };
            let yaml =
                format!("segments:\n  - {{name: beta, connection: {connection}, mode: lookup}}\n");
            let document = segments_document(&segments_file(&yaml)).unwrap();
            let segments: Segments = setup.build(&document.segments);
            semaffore_testhelpers::flag_set(
                format!("set{at}"),
                Vec::new(),
                (BTreeMap::new(), Queries::default()),
                "v".to_owned(),
                Arc::new(AtomicU64::new(0)),
            )
            .with_segments(BTreeMap::new(), Some(SegmentsHandle(Arc::new(segments))))
        })
        .collect();
    let registry = Arc::new(Registry::default());
    registry.store(snapshot_of(sets));
    registry
}

/// The first round of the holder starts a `segments hold refresh` span for each flag set's binding with a due held set.
#[rstest]
#[case::one_connection(&["a"], 1)]
#[case::two_connections(&["a", "b"], 2)]
#[tokio::test]
async fn run_holder_traced(#[case] connections: &[&str], #[case] want: usize) {
    let registry = serving(connections);
    let tracer = Started::default();
    let started = Arc::clone(&tracer.0);
    let waiter = Arc::new(ManualWaiter::new());
    let (stop, stopped) = watch::channel(false);
    let task = tokio::spawn({
        let waiter = Arc::clone(&waiter);
        async move {
            semaffore_segments::run_holder_traced(
                registry,
                waiter.as_ref(),
                stopped,
                Some(Arc::new(tracer)),
            )
            .await;
        }
    });
    let spans = async || started.lock().unwrap().len() >= want;
    assert!(
        wait_until(Duration::from_millis(1), spans).await,
        "no round"
    );
    stop.send_replace(true);
    tokio::time::timeout(test_timeout(), task)
        .await
        .expect("the stop ends the holder")
        .unwrap();
    let operations: BTreeSet<String> = started
        .lock()
        .unwrap()
        .iter()
        .map(|(component, operation)| format!("{component:?} {operation}"))
        .collect();
    assert_eq!(started.lock().unwrap().len(), want);
    assert_eq!(
        operations,
        BTreeSet::from(["Segments hold refresh".to_owned()])
    );
}

/// The watcher runs passes for the bindings of its own connection only.
#[rstest]
#[case::its_connection("a", true)]
#[case::another_connection("other", false)]
#[tokio::test]
async fn run_meta_watch(#[case] watched: &str, #[case] passed: bool) {
    let registry = serving(&["a"]);
    let waiter = Arc::new(ManualWaiter::new());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let watch = MetaWatch {
        connection: watched.to_owned(),
        registry,
        on_pass: passes.hook(),
        tracer: None,
    };
    let task = tokio::spawn({
        let waiter = Arc::clone(&waiter);
        async move {
            semaffore_segments::run_meta_watch(watch, waiter.as_ref(), |_| Duration::ZERO, stopped)
                .await;
        }
    });
    // twenty ticks, each taken by the loop before the next: two simulated seconds
    for tick in 1..=20_u64 {
        let armed = wait_until(Duration::from_millis(1), async || waiter.waits() >= tick).await;
        assert!(armed, "the loop waits for its tick");
        let idle = tokio::time::timeout(test_timeout(), passes.idle()).await;
        assert!(idle.is_ok(), "every started pass ends");
        waiter.tick();
    }
    let taken = wait_until(Duration::from_millis(1), async || waiter.waits() > 20).await;
    assert!(taken, "the last tick is taken");
    stop.send_replace(true);
    tokio::time::timeout(test_timeout(), task)
        .await
        .expect("the stop ends the watcher")
        .unwrap();
    assert_eq!(passes.started() > 0, passed);
}
