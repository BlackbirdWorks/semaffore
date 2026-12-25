//! The check of the store of each flag set after the start (semaphore `segBinding.probe` and `reportErrors`): asked until
//! it passes, off the request path, a failure told once while it stays the same, with no flag set, key or id.

#![cfg(test)]

use semaffore_testhelpers::checked_by_file;
use semaffore_testhelpers::probe_store;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use semaffore_config::SegmentsDocument;
use semaffore_core::poll::{MetaWatch, run_holder_traced, run_meta_watch};
use semaffore_core::segments::{ConnStates, InitError, SegmentSetup, Segments, Store};
use semaffore_core::state::{Registry, SegmentsHandle, Snapshot};
use semaffore_core::trace::Trace;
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
        call: semaffore_core::segments::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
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

struct PassCase {
    name: &'static str,
    /// One flag set for each: its segments file, and what its store does.
    sets: &'static [(&'static str, Fault)],
    /// The level of each line of a failed check.
    check: &'static str,
    /// The warnings and the detail lines of sets that could not be refreshed.
    refresh: (usize, usize),
}
fn pass_cases() -> [PassCase; 8] {
    let case = |name, sets, check, refresh| PassCase {
        name,
        sets,
        check,
        refresh,
    };
    [
        case(
            "lookup segments, the reads work",
            &[(LOOKUP, Fault::None)],
            "WARN",
            (0, 0),
        ),
        case(
            "lookup segments, every command refused",
            &[(LOOKUP, Fault::MetadataDenied)],
            "DEBUG",
            (0, 0),
        ),
        case(
            "a snapshot set that was read",
            &[(SNAPSHOT, Fault::None)],
            "WARN",
            (0, 0),
        ),
        case(
            "every snapshot set fails",
            &[(SNAPSHOT, Fault::Down)],
            "DEBUG",
            (0, 1),
        ),
        case(
            "the sets of one flag set fail, those of another are read",
            &[(SNAPSHOT, Fault::Down), (SNAPSHOT, Fault::None)],
            "WARN",
            (1, 0),
        ),
        case(
            "the sets of every flag set fail",
            &[(SNAPSHOT, Fault::Down), (SNAPSHOT, Fault::Down)],
            "DEBUG",
            (0, 2),
        ),
        case(
            "one set of another type says nothing of the store",
            &[(SNAPSHOT, Fault::WrongType)],
            "WARN",
            (1, 0),
        ),
        case(
            "a set of another type is told beside a store that fails",
            &[(SNAPSHOT, Fault::WrongType), (SNAPSHOT, Fault::Down)],
            "DEBUG",
            (1, 1),
        ),
    ]
}

#[tokio::test]
async fn the_lines_of_a_pass_are_detail_while_the_connection_is_down_for_every_flag_set() {
    let log = capture_logs();
    let mut seen = 0;
    for case in pass_cases() {
        let states = ConnStates::default();
        // a document of its own for each flag set, all alive at once: the file is told apart by its address
        let files: Vec<_> = case.sets.iter().map(|&(yaml, _)| file(yaml)).collect();
        let sets = case
            .sets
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
        let watched = Watched::over(sets).await;
        watched.ten_seconds().await;
        watched.end().await;
        let text = log.text();
        let all: Vec<&str> = text.lines().skip(seen).collect();
        seen = text.lines().count();
        let checks: Vec<&&str> = all
            .iter()
            .filter(|line| line.contains("the segment store check"))
            .collect();
        assert_eq!(checks.len(), case.sets.len(), "{}: {all:?}", case.name);
        for line in checks {
            assert!(line.contains(case.check), "{}: {line}", case.name);
            assert!(
                line.contains("the segment store check: valkey segment: init failed: the command SSCAN is not available: valkey segment: store returned an error"),
                "{}: {line}",
                case.name
            );
        }
        let refreshed = |level: &str| {
            all.iter()
                .filter(|line| line.contains("it keeps the last good set"))
                .filter(|line| line.contains(level))
                .count()
        };
        assert_eq!(
            (refreshed("WARN"), refreshed("DEBUG")),
            case.refresh,
            "{}: {all:?}",
            case.name
        );
    }
}

#[tokio::test]
async fn the_line_of_held_sets_is_detail_while_the_connection_is_down() {
    struct Case {
        name: &'static str,
        /// A lookup that failed before the step: the connection is down.
        looked_up: bool,
        level: &'static str,
    }
    let case = |name, looked_up, level| Case {
        name,
        looked_up,
        level,
    };
    let cases = [
        case("nothing says the connection is down", false, "WARN"),
        case("a lookup failed: the connection is down", true, "DEBUG"),
    ];
    let log = capture_logs();
    let mut seen = 0;
    for case in cases {
        let store = Arc::new(MemoryStore::new());
        store.set_down(true);
        let segments = Arc::new(segments(LOOKUP, &store));
        if case.looked_up {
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
                .skip(seen)
                .any(|line| line.contains("held segment sets"))
        };
        assert!(
            wait_until(Duration::from_millis(1), Duration::from_secs(10), told).await,
            "{}",
            case.name
        );
        stop.send_replace(true);
        task.await.unwrap();
        let text = log.text();
        let held: Vec<&str> = text
            .lines()
            .skip(seen)
            .filter(|line| line.contains("held segment sets could not be read"))
            .collect();
        seen = text.lines().count();
        assert_eq!(held.len(), 1, "{}: {held:?}", case.name);
        assert!(
            held.iter().all(|line| line.contains(case.level)),
            "{}: {held:?}",
            case.name
        );
    }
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
    let done = wait_until(
        Duration::from_millis(1),
        Duration::from_secs(10),
        async || {
            waiter.tick();
            passes.idle().await;
            handles.iter().all(|handle| !handle.0.needs_probe("a"))
        },
    )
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

#[tokio::test]
async fn a_failing_check_is_sent_once_a_second_and_told_once_for_each_segments_file() {
    struct Case {
        name: &'static str,
        /// The segments files of each flag set.
        sets: &'static [&'static [usize]],
        files: usize,
    }
    let case = |name, sets, files| Case { name, sets, files };
    // semaphore: 10 refused sends and one warning in 10 s for one segments file, however many flag sets read it
    let cases = [
        case("one flag set", &[&[0]], 1),
        case("two flag sets, a file each", &[&[0], &[1]], 2),
        case("three flag sets of one file", &[&[0], &[0], &[0]], 1),
        case(
            "three flag sets of one file and one with its own",
            &[&[0], &[0], &[0], &[1]],
            2,
        ),
        case("two files in one flag set, one shared", &[&[0, 1], &[0]], 2),
    ];
    let log = capture_logs();
    for case in cases {
        let store = Arc::new(MemoryStore::new());
        store.script_init(std::iter::repeat_n(
            Some(Err(InitError::Command("SMISMEMBER"))),
            100,
        ));
        let states = ConnStates::default();
        let files = [file(LOOKUP), file(SECOND)];
        let sets = case
            .sets
            .iter()
            .map(|of| {
                let own: Vec<_> = of.iter().map(|&at| &files[at]).collect();
                Arc::new(flag_set(&states, &store, &own))
            })
            .collect();
        let told = log.lines_with(LINE);
        let watched = Watched::over(sets).await;
        for seconds in [10, 20] {
            watched.ten_seconds().await;
            assert_eq!(
                store.init_plans().len(),
                seconds * case.files,
                "{}",
                case.name
            );
        }
        assert_eq!(log.lines_with(LINE) - told, case.files, "{}", case.name);
        watched.end().await;
    }
}

#[tokio::test]
async fn a_store_that_fails_and_recovers_is_told_once_for_each_change() {
    struct Case {
        name: &'static str,
        yaml: &'static str,
        lookups: bool,
        down: [usize; 4],
        up: [usize; 4],
    }
    // `is failing`, `fails`, `recovered`, `works again`: a lookup tells the first and the third, the watcher the others
    let cases = [
        Case {
            name: "lookup",
            yaml: LOOKUP,
            lookups: true,
            down: [1, 1, 0, 0],
            up: [1, 1, 1, 1],
        },
        Case {
            name: "snapshot, no lookup",
            yaml: SNAPSHOT,
            lookups: false,
            down: [0, 1, 0, 0],
            up: [0, 1, 0, 1],
        },
    ];
    let lines = [
        "a segment store is failing",
        "a segment store fails: its segments are STORE_ERROR or STALE",
        "a segment store recovered",
        "a segment store works again",
    ];
    let log = capture_logs();
    let mut seen = [0; 4];
    for case in cases {
        let store = Arc::new(MemoryStore::new());
        store.set_down(true);
        let segments = Arc::new(segments(case.yaml, &store));
        let watched = Watched::over(vec![Arc::clone(&segments)]).await;
        let count = || std::array::from_fn(|at| log.lines_with(lines[at]) - seen[at]);
        for (down, want) in [(true, case.down), (false, case.up)] {
            store.set_down(down);
            for _ in 0..2 {
                if case.lookups {
                    segments
                        .prefetch_traced(&[("beta", "u")], &Trace::off())
                        .await;
                }
                watched.ten_seconds().await;
            }
            let got: [usize; 4] = count();
            assert_eq!(got, want, "{}, down {down}: {}", case.name, log.text());
        }
        seen = std::array::from_fn(|at| log.lines_with(lines[at]));
        watched.end().await;
    }
}
