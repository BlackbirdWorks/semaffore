//! The check of the store of each flag set after the start (semaphore `segBinding.probe` and `reportErrors`): asked until
//! it passes, off the request path, a failure told once while it stays the same, with no flag set, key or id.

#![cfg(test)]

use semaffore_testhelpers::checked_by_file;
use semaffore_testhelpers::probe_store;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use rstest::rstest;
use semaffore_config::SegmentsDocument;
use semaffore_core::{
    ConnStates, InitError, MetaWatch, Registry, SegmentSetup, Segments, SegmentsHandle, Snapshot,
    Store, Trace, run_holder_traced, run_meta_watch,
};
use semaffore_eval::Queries;
use semaffore_testhelpers::{
    ManualTicker, ManualWaiter, MemoryStore, Passes, capture_logs, wait_until,
};
use tokio::sync::watch;

const LOOKUP: &str = "segments:\n  - {name: beta, connection: a, mode: lookup}\n";
const SNAPSHOT: &str = "segments:\n  - {name: beta, connection: a, mode: snapshot}\n";

const SECOND: &str = "segments:\n  - {name: gamma, connection: a, mode: lookup}\n";

const LINE: &str = "a segment could not be refreshed";

fn setup(states: &ConnStates, store: &Arc<MemoryStore>) -> SegmentSetup {
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(store);
    SegmentSetup {
        states: states.clone(),
        call: semaffore_core::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    }
}

fn segments(yaml: &str, store: &Arc<MemoryStore>) -> Segments {
    setup(&ConnStates::default(), store).build(&file(yaml).segments)
}

fn file(yaml: &str) -> Arc<SegmentsDocument> {
    Arc::new(
        semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
            .unwrap(),
    )
}

/// The segments of a flag set that reads `files`, as the loader makes them.
fn flag_set(
    states: &ConnStates,
    store: &Arc<MemoryStore>,
    files: &[&Arc<SegmentsDocument>],
) -> Segments {
    let setup = setup(states, store);
    let definitions: Vec<_> = files.iter().flat_map(|f| f.segments.clone()).collect();
    checked_by_file(setup.build(&definitions), &setup, files.iter().copied())
}

#[tokio::test]
async fn a_failed_check_is_returned_once_until_it_changes_and_nothing_is_asked_after_a_pass() {
    struct Case {
        name: &'static str,
        answer: Option<Result<(), InitError>>,
        want: Option<InitError>,
        asked: usize,
    }
    const SMISMEMBER: InitError = InitError::Command("SMISMEMBER");
    let case = |name, answer, want, asked| Case {
        name,
        answer,
        want,
        asked,
    };
    let cases = [
        case(
            "not connected: told",
            None,
            Some(InitError::NotConnected),
            1,
        ),
        case("not connected again: quiet", None, None, 2),
        case("refused: told", Some(Err(SMISMEMBER)), Some(SMISMEMBER), 3),
        case("the same again: quiet", Some(Err(SMISMEMBER)), None, 4),
        case(
            "another failure: told",
            Some(Err(InitError::Transaction("refused"))),
            Some(InitError::Transaction("refused")),
            5,
        ),
        case("passed", Some(Ok(())), None, 6),
        case(
            "after a pass nothing is asked",
            Some(Err(SMISMEMBER)),
            None,
            6,
        ),
    ];
    let store = Arc::new(MemoryStore::new());
    store.script_init(cases.iter().map(|case| case.answer));
    let segments = segments(LOOKUP, &store);
    assert!(
        !segments.needs_probe("other"),
        "a connection nothing here uses"
    );
    for case in cases {
        assert_eq!(
            probe_store(&segments, "a", None).await.first().copied(),
            case.want,
            "{}",
            case.name
        );
        assert_eq!(store.init_plans().len(), case.asked, "{}", case.name);
    }
}

/// What the store of one flag set does beyond refusing the check.
#[derive(Clone, Copy)]
enum Fault {
    /// Every read works.
    None,
    /// The store cannot be reached.
    Down,
    /// The check was refused the metadata read too: every command is refused.
    MetadataDenied,
    /// The key of the set holds a value of another type.
    WrongType,
}

// `sets`: one flag set for each: its segments file, and what its store does. `check`: the level of each line of a
// failed check. `refresh`: the warnings and the detail lines of sets that could not be refreshed.
#[rstest]
#[case::lookup_segments_the_reads_work(&[(LOOKUP, Fault::None)], "WARN", (0, 0))]
#[case::lookup_segments_every_command_refused(&[(LOOKUP, Fault::MetadataDenied)], "DEBUG", (0, 0))]
#[case::a_snapshot_set_that_was_read(&[(SNAPSHOT, Fault::None)], "WARN", (0, 0))]
#[case::every_snapshot_set_fails(&[(SNAPSHOT, Fault::Down)], "DEBUG", (0, 1))]
#[case::the_sets_of_one_flag_set_fail_those_of_another_are_read(&[(SNAPSHOT, Fault::Down), (SNAPSHOT, Fault::None)], "WARN", (1, 0))]
#[case::the_sets_of_every_flag_set_fail(&[(SNAPSHOT, Fault::Down), (SNAPSHOT, Fault::Down)], "DEBUG", (0, 2))]
#[case::one_set_of_another_type_says_nothing_of_the_store(&[(SNAPSHOT, Fault::WrongType)], "WARN", (1, 0))]
#[case::a_set_of_another_type_is_told_beside_a_store_that_fails(&[(SNAPSHOT, Fault::WrongType), (SNAPSHOT, Fault::Down)], "DEBUG", (1, 1))]
#[tokio::test]
async fn the_lines_of_a_pass_are_detail_while_the_connection_is_down_for_every_flag_set(
    #[case] sets: &[(&str, Fault)],
    #[case] check: &str,
    #[case] refresh: (usize, usize),
) {
    let log = capture_logs();
    let states = ConnStates::default();
    // a document of its own for each flag set, all alive at once: the file is told apart by its address
    let files: Vec<_> = sets.iter().map(|&(yaml, _)| file(yaml)).collect();
    let flag_sets = sets
        .iter()
        .zip(&files)
        .map(|(&(_, fault), own)| {
            let store = Arc::new(MemoryStore::new());
            store.script_init([Some(Err(InitError::Command("SSCAN")))]);
            match fault {
                Fault::None => {}
                Fault::Down => store.set_down(true),
                Fault::MetadataDenied => store.deny_meta_check(),
                Fault::WrongType => store.set_wrong_type(true),
            }
            Arc::new(flag_set(&states, &store, &[own]))
        })
        .collect();
    let watched = Watched::over(flag_sets).await;
    watched.ten_seconds().await;
    watched.end().await;
    let text = log.text();
    let all: Vec<&str> = text.lines().collect();
    let checks: Vec<&&str> = all
        .iter()
        .filter(|line| line.contains("the segment store check"))
        .collect();
    assert_eq!(checks.len(), sets.len(), "{all:?}");
    for line in checks {
        assert!(line.contains(check), "{line}");
        assert!(
            line.contains("the segment store check: valkey segment: init failed: the command SSCAN is not available: valkey segment: store returned an error"),
            "{line}"
        );
    }
    let refreshed = |level: &str| {
        all.iter()
            .filter(|line| line.contains("it keeps the last good set"))
            .filter(|line| line.contains(level))
            .count()
    };
    assert_eq!((refreshed("WARN"), refreshed("DEBUG")), refresh, "{all:?}");
}

// `looked_up`: a lookup failed before the step, so the connection is down.
#[rstest]
#[case::nothing_says_the_connection_is_down(false, "WARN")]
#[case::a_lookup_failed_the_connection_is_down(true, "DEBUG")]
#[tokio::test]
async fn the_line_of_held_sets_is_detail_while_the_connection_is_down(
    #[case] looked_up: bool,
    #[case] level: &str,
) {
    let log = capture_logs();
    let store = Arc::new(MemoryStore::new());
    store.set_down(true);
    let segments = Arc::new(segments(LOOKUP, &store));
    if looked_up {
        segments
            .prefetch_traced(&[("beta", "u")], &Trace::off())
            .await;
    }
    let registry = Arc::new(Registry::new());
    registry.store(Snapshot::new(vec![
        semaffore_testhelpers::flag_set(
            "set".to_owned(),
            Vec::new(),
            (BTreeMap::new(), Queries::default()),
            "v".to_owned(),
            Arc::new(AtomicU64::new(0)),
        )
        .with_segments(BTreeMap::new(), Some(SegmentsHandle(segments))),
    ]));
    let waiter = Arc::new(ManualWaiter::new());
    let (stop, stopped) = watch::channel(false);
    let task = tokio::spawn({
        let waiter = Arc::clone(&waiter);
        async move { run_holder_traced(registry, waiter.as_ref(), stopped, None).await }
    });
    let told = async || {
        log.text()
            .lines()
            .any(|line| line.contains("held segment sets"))
    };
    assert!(wait_until(Duration::from_millis(1), told).await);
    stop.send_replace(true);
    task.await.unwrap();
    let text = log.text();
    let held: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("held segment sets could not be read"))
        .collect();
    assert_eq!(held.len(), 1, "{held:?}");
    assert!(held.iter().all(|line| line.contains(level)), "{held:?}");
}

/// Semaphore `lazyBinding.Init` and `ErrNotConnected`: the check of a store that is not connected is told once, in the
/// relay's own words.
#[tokio::test]
async fn a_store_that_is_not_connected_is_told_once_by_the_watcher() {
    let log = capture_logs();
    let store = Arc::new(MemoryStore::new());
    store.script_init([None, None, None, None]);
    let watched = Watched::over(vec![Arc::new(segments(LOOKUP, &store))]).await;
    watched.ten_seconds().await;
    watched.end().await;
    let text = log.text();
    let lines: Vec<&str> = text
        .lines()
        .filter(|line| line.contains("the segment store check"))
        .collect();
    assert!(store.init_plans().len() > 1, "asked again");
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert!(
        lines.iter().all(|line| line.contains("WARN")
            && line.contains("error=connection \"a\": the segment store check: the segment store is not connected")),
        "{lines:?}"
    );
}

#[tokio::test]
async fn the_watcher_checks_each_flag_set_at_its_ticks_until_it_passes() {
    let log = capture_logs();
    let store = Arc::new(MemoryStore::new());
    let refused = Some(Err(InitError::Command("SMISMEMBER")));
    // the first flag set is refused twice and then passes; the second passes at once
    store.script_init([refused, Some(Ok(())), refused, Some(Ok(()))]);
    let handles: Vec<SegmentsHandle> = (0..2)
        .map(|_| SegmentsHandle(Arc::new(segments(LOOKUP, &store))))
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
    let waiter = Arc::new(ManualWaiter::new());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let task = tokio::spawn({
        let (waiter, passes) = (Arc::clone(&waiter), Arc::clone(&passes));
        async move {
            run_meta_watch(
                MetaWatch {
                    connection: "a".to_owned(),
                    registry,
                    on_pass: passes.hook(),
                    tracer: None,
                },
                waiter.as_ref(),
                |_| Duration::ZERO,
                stopped,
            )
            .await;
        }
    });
    let done = wait_until(Duration::from_millis(1), async || {
        waiter.tick();
        passes.idle().await;
        handles.iter().all(|handle| !handle.0.needs_probe("a"))
    })
    .await;
    assert!(done, "{}", log.text());
    assert_eq!(store.init_plans().len(), 4);
    assert_eq!(log.lines_with(LINE), 1, "{}", log.text());
    stop.send_replace(true);
    task.await.unwrap();
}

struct Watched {
    waiter: Arc<ManualWaiter>,
    passes: Arc<Passes>,
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl Watched {
    /// The watcher over one flag set for each of `sets`, its first wait registered.
    async fn over(sets: Vec<Arc<Segments>>) -> Self {
        let states = sets
            .into_iter()
            .enumerate()
            .map(|(at, segments)| {
                semaffore_testhelpers::flag_set(
                    format!("set{at}"),
                    Vec::new(),
                    (BTreeMap::new(), Queries::default()),
                    "v".to_owned(),
                    Arc::new(AtomicU64::new(0)),
                )
                .with_segments(BTreeMap::new(), Some(SegmentsHandle(segments)))
            })
            .collect();
        let registry = Arc::new(Registry::new());
        registry.store(Snapshot::new(states));
        let waiter = Arc::new(ManualWaiter::new());
        let passes = Arc::new(Passes::default());
        let (stop, stopped) = watch::channel(false);
        let task = tokio::spawn({
            let (waiter, passes) = (Arc::clone(&waiter), Arc::clone(&passes));
            async move {
                run_meta_watch(
                    MetaWatch {
                        connection: "a".to_owned(),
                        registry,
                        on_pass: passes.hook(),
                        tracer: None,
                    },
                    waiter.as_ref(),
                    |_| Duration::ZERO,
                    stopped,
                )
                .await;
            }
        });
        let watched = Self {
            waiter,
            passes,
            stop,
            task,
        };
        watched.settled(1).await;
        watched
    }

    async fn settled(&self, waits: u64) {
        while self.waiter.waits() < waits {
            tokio::task::yield_now().await;
        }
    }

    /// Ten simulated seconds: a hundred ticks of 100 ms.
    async fn ten_seconds(&self) {
        for _ in 0..100 {
            let next = self.waiter.waits().saturating_add(1);
            self.waiter.tick();
            self.settled(next).await;
            self.passes.idle().await;
        }
    }

    async fn end(self) {
        self.stop.send_replace(true);
        self.task.await.unwrap();
    }
}

// `of_each`: the segments files of each flag set. `files_read`: the files that are read, each sent and told once.
// semaphore: 10 refused sends and one warning in 10 s for one segments file, however many flag sets read it
#[rstest]
#[case::one_flag_set(&[vec![0]], 1)]
#[case::two_flag_sets_a_file_each(&[vec![0], vec![1]], 2)]
#[case::three_flag_sets_of_one_file(&[vec![0], vec![0], vec![0]], 1)]
#[case::three_flag_sets_of_one_file_and_one_with_its_own(&[vec![0], vec![0], vec![0], vec![1]], 2)]
#[case::two_files_in_one_flag_set_one_shared(&[vec![0, 1], vec![0]], 2)]
#[tokio::test]
async fn a_failing_check_is_sent_once_a_second_and_told_once_for_each_segments_file(
    #[case] of_each: &[Vec<usize>],
    #[case] files_read: usize,
) {
    let log = capture_logs();
    let store = Arc::new(MemoryStore::new());
    store.script_init(std::iter::repeat_n(
        Some(Err(InitError::Command("SMISMEMBER"))),
        100,
    ));
    let states = ConnStates::default();
    let files = [file(LOOKUP), file(SECOND)];
    let sets = of_each
        .iter()
        .map(|of| {
            let own: Vec<_> = of.iter().map(|&at| &files[at]).collect();
            Arc::new(flag_set(&states, &store, &own))
        })
        .collect();
    let watched = Watched::over(sets).await;
    for seconds in [10, 20] {
        watched.ten_seconds().await;
        assert_eq!(store.init_plans().len(), seconds * files_read);
    }
    assert_eq!(log.lines_with(LINE), files_read);
    watched.end().await;
}

// `is failing`, `fails`, `recovered`, `works again`: a lookup tells the first and the third, the watcher the others
#[rstest]
#[case::lookup(LOOKUP, true, [1, 1, 0, 0], [1, 1, 1, 1])]
#[case::snapshot_no_lookup(SNAPSHOT, false, [0, 1, 0, 0], [0, 1, 0, 1])]
#[tokio::test]
async fn a_store_that_fails_and_recovers_is_told_once_for_each_change(
    #[case] yaml: &str,
    #[case] lookups: bool,
    #[case] down_want: [usize; 4],
    #[case] up_want: [usize; 4],
) {
    let lines = [
        "a segment store is failing",
        "a segment store fails: its segments are STORE_ERROR or STALE",
        "a segment store recovered",
        "a segment store works again",
    ];
    let log = capture_logs();
    let store = Arc::new(MemoryStore::new());
    store.set_down(true);
    let segments = Arc::new(segments(yaml, &store));
    let watched = Watched::over(vec![Arc::clone(&segments)]).await;
    let count = || std::array::from_fn(|at| log.lines_with(lines[at]));
    for (down, want) in [(true, down_want), (false, up_want)] {
        store.set_down(down);
        for _ in 0..2 {
            if lookups {
                segments
                    .prefetch_traced(&[("beta", "u")], &Trace::off())
                    .await;
            }
            watched.ten_seconds().await;
        }
        let got: [usize; 4] = count();
        assert_eq!(got, want, "down {down}: {}", log.text());
    }
    watched.end().await;
}
