//! A connection fails for the flag sets served when a lookup on it fails, or every snapshot set on it does, however many
//! flag sets share a segments file (semaphore `connectionFailing`).

#![cfg(test)]

use semaffore_testhelpers::snapshot_of;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{
    BoxFuture, Command, ConnStates, MetaRead, MetaWatch, Registry, Reply, SegmentSetup, Segments,
    SegmentsHandle, Store, StoreError, Trace, default_key, run_meta_watch,
};
use semaffore_eval::Queries;
use semaffore_testhelpers::{
    ManualTicker, ManualWaiter, MemoryStore, Passes, capture_logs, within_test_timeout,
};
use tokio::sync::watch;

/// A store that cannot be asked about the sets of these segments: not for their members, nor for a lookup.
struct Fails {
    held: MemoryStore,
    keys: Vec<String>,
}

impl Store for Fails {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        if self.keys.is_empty() {
            return self.held.round_trip(commands);
        }
        Box::pin(async { Err(StoreError::Unavailable) })
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        if self.keys.iter().any(|failing| failing == key) {
            return Box::pin(async { Err(StoreError::Unavailable) });
        }
        self.held.members(key)
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        self.held.metadata(keys)
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        self.held.version(key)
    }
}

const TWO_SETS: &str = "  - {name: sa, connection: a, mode: snapshot}\n  - {name: sb, connection: a, mode: snapshot}\n";
const WITH_A_LOOKUP: &str = "  - {name: sa, connection: a, mode: snapshot}\n  - {name: look, connection: a, mode: lookup, lru: {enabled: false, hold: false}}\n";
const FILE_A: &str = "  - {name: sa, connection: a, mode: snapshot}\n";
const FILE_B: &str = "  - {name: sb, connection: a, mode: snapshot}\n";

/// One binding for each file, its sets loaded or failed, and its lookups asked once.
async fn built(files: &[&str], failing: &[&str]) -> Vec<Arc<Segments>> {
    let held = MemoryStore::new();
    let key = |name: &&str| default_key("", name, semaffore_config::Layout::Set);
    for name in ["sa", "sb", "look"] {
        held.put_set(&key(&name), &["alice"]);
    }
    let store: Arc<dyn Store> = Arc::new(Fails {
        held,
        keys: failing.iter().map(key).collect(),
    });
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let mut built = Vec::new();
    for file in files {
        let body = semaffore_testhelpers::segments_file(&format!("segments:\n{file}"));
        let document = semaffore_testhelpers::segments_document(&body).unwrap();
        let segments = Arc::new(setup.build(&document.segments));
        let _failed = segments.refresh().await;
        if file.contains("name: look") {
            segments
                .prefetch_traced(&[("look", "alice")], &Trace::off())
                .await;
        }
        built.push(segments);
    }
    built
}

/// Two flag sets take each file. `failing`: the segments that the store cannot be asked about.
#[rstest]
#[case::every_snapshot_set_of_a_shared_file_fails(&[TWO_SETS], &["sa", "sb"], 1)]
#[case::one_snapshot_set_of_a_shared_file_fails(&[TWO_SETS], &["sa"], 0)]
#[case::no_set_fails(&[TWO_SETS], &[], 0)]
#[case::a_lookup_fails_beside_a_loaded_set(&[WITH_A_LOOKUP], &["look"], 1)]
#[case::every_set_of_two_files_fails(&[FILE_A, FILE_B], &["sa", "sb"], 1)]
#[case::the_set_of_one_of_two_files_fails(&[FILE_A, FILE_B], &["sa"], 0)]
#[tokio::test]
async fn the_state_of_a_connection_over_shared_files(
    #[case] files: &[&str],
    #[case] failing: &[&str],
    #[case] told: usize,
) {
    let log = capture_logs();
    let bindings = built(files, failing).await;
    let sets = bindings
        .iter()
        .flat_map(|binding| [binding, binding])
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
    let registry = Arc::new(Registry::new());
    registry.store(snapshot_of(sets));
    let waiter = Arc::new(ManualWaiter::new());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let task = {
        let (waiter, on_pass) = (Arc::clone(&waiter), passes.hook());
        tokio::spawn(async move {
            run_meta_watch(
                MetaWatch {
                    connection: "a".to_owned(),
                    registry,
                    on_pass,
                    tracer: None,
                },
                waiter.as_ref(),
                |_| Duration::ZERO,
                stopped,
            )
            .await;
        })
    };

    // the pass of the first tick reads the sets; the second tick tells the state of the connection
    for waits in 1..=3 {
        within_test_timeout("the next wait of the watcher", async {
            while waiter.waits() < waits {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        passes.idle().await;
        if waits < 3 {
            waiter.tick();
        }
    }

    assert_eq!(log.lines_with("a segment store fails"), told);
    let _ = stop.send(true);
    task.await.unwrap();
}
