//! The text of a failed read of the segment metadata: it names every followed segment whose metadata is failed, in
//! name order, whichever group the tick read (semaphore `RefreshMeta`, which reads all of them at every call).

use rstest::rstest;
use semaffore_core::{
    CallBound, ConnStates, FileId, MetaRead, Normalize, Registry, SegmentSetup, Segments,
    SegmentsHandle, Store, StoreError,
};
use semaffore_eval::Queries;
use semaffore_segments::{MetaWatch, run_meta_watch};
use semaffore_testhelpers::{
    LogCapture, ManualTicker, ManualWaiter, Passes, ScriptedStore, StoreCall, announced,
    capture_logs, snapshot_of, within_test_timeout,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// `s` follows its metadata at the snapshot interval (5 s) and `l` at the lookup interval, which `v` sets to 3 s:
/// the two are read on different ticks. `f` is a set that never fails, so the connection is not down.
const SEGMENTS: &str = "segments:
  - {name: s, connection: a, mode: snapshot}
  - {name: f, connection: a, mode: snapshot, version: {value: x}}
  - {name: l, connection: a, mode: lookup}
  - {name: v, connection: a, mode: lookup, version: {key: ver, interval: 3s}}
";

#[derive(Clone, Copy)]
enum Do {
    /// The metadata read of this segment fails from now on.
    Fail(&'static str),
    /// It is answered again.
    Answer(&'static str),
    /// The store refuses the metadata read of this segment from now on.
    Deny(&'static str),
    /// Every metadata call runs out of time from now on.
    TimeOut,
    /// Every call of the store fails, or works again.
    Down(bool),
    /// The clock of the segments moves on by this many seconds, past the wait after a denial.
    Wait(u64),
    /// The watcher ticks this many times, 100 ms each.
    Ticks(u64),
}

fn apply(store: &ScriptedStore, clock: &ManualTicker, step: Do) {
    let put = |name, read| {
        store
            .data()
            .put_meta(&semaffore_core::meta_key("", name), read);
    };
    match step {
        Do::Fail(name) => put(name, MetaRead::Failed),
        Do::Answer(name) => put(name, announced(1)),
        Do::Deny(name) => put(name, MetaRead::Denied),
        Do::TimeOut => store.fail(StoreCall::Metadata, StoreError::Timeout),
        Do::Down(down) => store.data().set_down(down),
        Do::Wait(seconds) => clock.advance(Duration::from_secs(seconds)),
        Do::Ticks(_) => {}
    }
}

async fn built(store: &Arc<ScriptedStore>, clock: &Arc<ManualTicker>) -> Arc<Segments> {
    let shared: Arc<dyn Store> = Arc::<ScriptedStore>::clone(store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(clock),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
    };
    let body = semaffore_testhelpers::segments_file(SEGMENTS);
    let file = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
    let files = [(
        FileId::new("audiences", "s.yaml", body.as_bytes()),
        Arc::clone(&file),
    )];
    let segments = setup
        .build(&file.segments)
        .checked_by_object(&setup, &files);
    segments.follow_meta().await;
    assert_eq!(segments.refresh().await, 0, "the first load");
    Arc::new(segments)
}

/// Runs the watcher of `a` through the steps and gives what was logged.
async fn watched(steps: &[Do]) -> LogCapture {
    let log = capture_logs();
    let store = Arc::new(ScriptedStore::new());
    let clock = Arc::new(ManualTicker::default());
    store.data().put_version("ver", "1");
    for name in ["s", "l"] {
        apply(&store, &clock, Do::Answer(name));
    }
    let segments = built(&store, &clock).await;
    let registry = Arc::new(Registry::default());
    let set = semaffore_testhelpers::flag_set(
        "set".to_owned(),
        Vec::new(),
        (BTreeMap::new(), Queries::default()),
        "v".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
    .with_segments(BTreeMap::new(), Some(SegmentsHandle(segments)));
    registry.store(snapshot_of(vec![set]));
    let waiter = Arc::new(ManualWaiter::new());
    let passes = Arc::new(Passes::default());
    let stop = CancellationToken::new();
    let stopped = stop.clone();
    let watch = MetaWatch {
        connection: "a".to_owned(),
        registry,
        on_pass: passes.hook(),
        tracer: None,
    };
    let task = tokio::spawn({
        let waiter = Arc::clone(&waiter);
        async move { run_meta_watch(watch, waiter.as_ref(), |_| Duration::ZERO, stopped).await }
    });
    within_test_timeout("the watcher ticks", async {
        for step in steps {
            apply(&store, &clock, *step);
            let Do::Ticks(ticks) = step else { continue };
            for _ in 0..*ticks {
                while waiter.waits() == 0 {
                    tokio::task::yield_now().await;
                }
                let next = waiter.waits().saturating_add(1);
                waiter.tick();
                while waiter.waits() < next {
                    tokio::task::yield_now().await;
                }
                passes.idle().await;
            }
        }
    })
    .await
    .unwrap();
    stop.cancel();
    task.await.unwrap();
    log
}

/// The whole text of each metadata line.
fn metadata_texts(log: &LogCapture) -> Vec<String> {
    log.text()
        .lines()
        .filter(|line| line.contains("the metadata of the segment writer could not be read"))
        .filter_map(|line| line.split_once(" error=").map(|(_, text)| text.to_owned()))
        .collect()
}

/// Each metadata line as its level and the segments it names, in the order of the text.
fn metadata_lines(log: &LogCapture) -> Vec<String> {
    log.text()
        .lines()
        .filter(|line| line.contains("the metadata of the segment writer could not be read"))
        .map(|line| {
            let level = line.split_whitespace().nth(1).unwrap_or_default();
            let names: Vec<&str> = line
                .split("metadata of \"")
                .skip(1)
                .filter_map(|part| part.split('"').next())
                .collect();
            format!("{level} {}", names.join(","))
        })
        .collect()
}

#[rstest]
#[case::both_groups_from_the_first_poll(
    vec![Do::Fail("s"), Do::Fail("l"), Do::Ticks(160)],
    vec!["WARN l,s"],
)]
// the lookups are read at 3 s, before the snapshots at 5 s: the text grows once. A lookup call is then the last one
// of the connection, so it counts as down and the line is detail
#[case::one_group_fails_first(
    vec![Do::Ticks(1), Do::Fail("s"), Do::Fail("l"), Do::Ticks(160)],
    vec!["DEBUG l", "WARN l,s"],
)]
#[case::one_group_fails_while_the_other_is_read(
    vec![Do::Fail("s"), Do::Ticks(160)],
    vec!["WARN s"],
)]
#[case::one_group_recovers(
    vec![Do::Fail("s"), Do::Fail("l"), Do::Ticks(70), Do::Answer("l"), Do::Ticks(90)],
    vec!["WARN l,s", "WARN s"],
)]
// the lookups are read at 9 s and the snapshots at 10 s: between the two only `s` is still failed
#[case::full_recovery_and_a_new_failure(
    vec![
        Do::Fail("s"), Do::Fail("l"), Do::Ticks(70), Do::Answer("s"), Do::Answer("l"),
        Do::Ticks(90), Do::Fail("l"), Do::Ticks(60),
    ],
    vec!["WARN l,s", "WARN s", "DEBUG l"],
)]
#[tokio::test]
async fn a_metadata_failure_names_every_failed_segment(
    #[case] steps: Vec<Do>,
    #[case] want: Vec<&str>,
) {
    assert_eq!(metadata_lines(&watched(&steps).await), want);
}

/// A store that is down: the connection is down, so its state line warns and the metadata line is detail. The text
/// grows once as the second group fails and shrinks once as the first recovers, and the recovery of the connection is
/// told once. Every segment of the file has a metadata key, `f` and `v` too.
#[rstest]
#[tokio::test]
async fn a_store_that_is_down_is_told_once_and_recovers_once() {
    let log = watched(&[
        Do::Ticks(1),
        Do::Down(true),
        Do::Ticks(160),
        Do::Down(false),
        Do::Ticks(100),
    ])
    .await;
    assert_eq!(
        metadata_lines(&log),
        vec!["DEBUG l,v", "DEBUG f,l,s,v", "DEBUG f,s"]
    );
    assert_eq!(
        (
            log.lines_with("a segment store fails"),
            log.lines_with("a segment store works again"),
        ),
        (1, 1)
    );
}

/// The whole text: one entry for each failed segment, with the kind of the store and the error of its own last read.
#[rstest]
#[case::one_error(
    vec![Do::Fail("s"), Do::Fail("l"), Do::Ticks(50)],
    vec![
        "custom segment: metadata of \"l\": the segment store is unavailable; \
         custom segment: metadata of \"s\": the segment store is unavailable",
    ],
)]
// `s` fails at the first snapshot read, then the lookup read of 3 s runs out of time
#[case::each_entry_has_its_own_error(
    vec![Do::Fail("s"), Do::Ticks(10), Do::TimeOut, Do::Ticks(25)],
    vec![
        "custom segment: metadata of \"s\": the segment store is unavailable",
        "custom segment: metadata of \"l\": the segment store did not answer in time; \
         custom segment: metadata of \"s\": the segment store is unavailable; \
         custom segment: metadata of \"v\": the segment store did not answer in time",
    ],
)]
#[tokio::test]
async fn a_metadata_failure_says_the_error_of_each_segment(
    #[case] steps: Vec<Do>,
    #[case] want: Vec<&str>,
) {
    assert_eq!(metadata_texts(&watched(&steps).await), want);
}

/// A denial forgets what failed for every segment of the connection, as semaphore `disableMeta` does: `l` fails at
/// the start, the snapshot call of 5 s is denied, and the first read after the wait, of the snapshots at 10 s, names
/// nothing. No lookup call runs between the wait and that read.
#[rstest]
#[tokio::test]
async fn a_denial_forgets_the_failures_of_the_segments_it_did_not_read() {
    let log = watched(&[
        Do::Fail("l"),
        Do::Ticks(30),
        Do::Deny("s"),
        Do::Ticks(65),
        Do::Answer("s"),
        Do::Wait(60),
        Do::Ticks(10),
    ])
    .await;
    assert_eq!(metadata_lines(&log), vec!["WARN l"]);
    assert_eq!(
        (
            log.lines_with("the user may not read the metadata of the segment writer"),
            log.lines_with("the user may read the metadata of the segment writer again"),
        ),
        (1, 1)
    );
}
