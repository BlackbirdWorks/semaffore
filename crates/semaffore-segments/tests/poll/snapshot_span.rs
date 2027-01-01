//! The status of the `segments snapshot refresh` span: an error for a failure that is new, not for one that repeats
//! (semaphore `refreshHolders` and `refreshMeta`, `endSpan`).

use rstest::rstest;
use semaffore_core::{
    CallBound, ConnStates, Due, FileId, MetaFault, MetaRead, PassLines, Registry, SegmentSetup,
    Segments, SegmentsHandle, SharedTracer, Store,
};
use semaffore_eval::Queries;
use semaffore_segments::{MetaWatch, run_meta_watch};
use semaffore_testhelpers::SpanStatuses;
use semaffore_testhelpers::snapshot_of;
use semaffore_testhelpers::{ManualTicker, ManualWaiter, MemoryStore, Passes, within_test_timeout};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;
use tokio::sync::watch;

fn set_up(store: &Arc<MemoryStore>) -> SegmentSetup {
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(store);
    SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    }
}

async fn content(setup: &SegmentSetup, segments: &str) -> Segments {
    let (built, failed) = loaded_content(setup, segments).await;
    assert_eq!(failed, 0);
    built
}

/// The segments of one content of the file, and how many of its sets did not load.
async fn loaded_content(setup: &SegmentSetup, segments: &str) -> (Segments, usize) {
    let body = semaffore_testhelpers::segments_file(&format!("segments:\n{segments}"));
    let file = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
    let files = [(
        FileId::new("audiences", "s.yaml", body.as_bytes()),
        Arc::clone(&file),
    )];
    let built = setup.build(&file.segments).checked_by_object(setup, &files);
    built.follow_meta().await;
    let failed = built.refresh().await;
    (built, failed)
}

async fn tick(segments: &Segments, tracer: &SharedTracer) {
    let mut lines = PassLines::default();
    segments
        .watch_pass_lines("a", Due::ALL, Some(tracer), &mut lines)
        .await;
}

/// Pulled whole at every pass, so that a failed pull is of the class of the read.
const FIXED: &str = "  - {name: s, connection: a, mode: snapshot, version: {value: x}}\n";
/// Pulled when its version key changes.
const KEYED: &str =
    "  - {name: k, connection: a, mode: snapshot, version: {key: ver, interval: 1s}}\n";
/// Follows the metadata of its writer; with none it is pulled whole at every pass.
const FOLLOWS: &str = "  - {name: s, connection: a, mode: snapshot}\n";
const FOLLOWING_LOOKUP: &str = "  - {name: l, connection: a, mode: lookup}\n";
const META: &str = "semaphore:segment:{s}:meta";
const LOOKUP_META: &str = "semaphore:segment:{l}:meta";

#[derive(Clone)]
enum Do {
    Down(bool),
    WrongType(bool),
    Bump(&'static str),
    FailMetaRead,
    Meta(&'static str, Option<MetaRead>),
}

fn apply(store: &MemoryStore, step: &Do) {
    match step {
        Do::Down(down) => store.set_down(*down),
        Do::WrongType(wrong) => store.set_wrong_type(*wrong),
        Do::Bump(value) => store.put_version("ver", value),
        Do::FailMetaRead => store.fail_meta_watch_after(0),
        Do::Meta(key, Some(read)) => store.put_meta(key, read.clone()),
        Do::Meta(key, None) => store.remove_meta(key),
    }
}

/// Each tick: what changes in the store before it, and whether its span is an error.
#[rstest]
#[case::first_failure_then_repeat(FIXED, vec![
    (vec![Do::Down(true)], true),
    (vec![], false),
    (vec![], false),
])]
#[case::change_of_class(FIXED, vec![
    (vec![Do::Down(true)], true),
    (vec![Do::Down(false), Do::WrongType(true)], true),
    (vec![], false),
    (vec![Do::WrongType(false), Do::Down(true)], true),
])]
#[case::recovery_then_the_same_class(FIXED, vec![
    (vec![Do::Down(true)], true),
    (vec![Do::Down(false)], false),
    (vec![Do::Down(true)], true),
])]
#[case::one_new_beside_one_repeated([FIXED, KEYED].concat(), vec![
    (vec![Do::WrongType(true)], true),
    (vec![], false),
    (vec![Do::Bump("2")], true),
    (vec![], false),
])]
#[case::metadata_that_cannot_be_read(FOLLOWS, vec![
    (vec![Do::FailMetaRead], true),
    (vec![Do::FailMetaRead], false),
    (vec![], false),
    (vec![Do::FailMetaRead], true),
])]
#[case::metadata_of_a_lookup_segment([FIXED, FOLLOWING_LOOKUP].concat(), vec![
    (vec![Do::FailMetaRead], true),
    (vec![Do::FailMetaRead], false),
])]
// semaphore joins one error for each segment, so a change in which ones fail is a new text
#[case::metadata_that_fails_for_another_segment([FOLLOWS, FOLLOWING_LOOKUP].concat(), vec![
    (vec![Do::Meta(META, Some(MetaRead::Failed))], true),
    (vec![Do::Meta(META, None), Do::Meta(LOOKUP_META, Some(MetaRead::Failed))], true),
    (vec![], false),
])]
#[case::newly_malformed_metadata([FIXED, FOLLOWING_LOOKUP].concat(), vec![
    (vec![Do::Meta(LOOKUP_META, Some(MetaRead::Bad(MetaFault::NotAHash)))], true),
    (vec![], false),
    (vec![Do::Meta(LOOKUP_META, None)], false),
    (vec![Do::Meta(LOOKUP_META, Some(MetaRead::Bad(MetaFault::NotAHash)))], true),
])]
#[case::unsupported_format_replaces_the_last_class(FOLLOWS, vec![
    (vec![Do::WrongType(true)], true),
    (vec![Do::Meta(META, Some(MetaRead::Unsupported(Some(2), false)))], false),
    (vec![Do::Meta(META, None)], true),
    (vec![], false),
])]
#[tokio::test]
async fn a_span_fails_for_a_new_failure_only(
    #[case] segments: impl AsRef<str>,
    #[case] ticks: Vec<(Vec<Do>, bool)>,
) {
    let store = Arc::new(MemoryStore::new());
    store.put_version("ver", "1");
    let built = content(&set_up(&store), segments.as_ref()).await;
    let statuses = SpanStatuses::of("snapshot refresh");
    let ended = statuses.clone();
    let tracer: SharedTracer = Arc::new(statuses);
    for (steps, _) in &ticks {
        for step in steps {
            apply(&store, step);
        }
        tick(&built, &tracer).await;
    }
    let want: Vec<bool> = ticks.iter().map(|(_, failed)| *failed).collect();
    assert_eq!(ended.ended(), want);
}

/// Publishes each of the segments as those of a flag set of its own.
fn publish(registry: &Registry, segments: &[&Arc<Segments>]) {
    let sets = segments.iter().enumerate().map(|(at, segments)| {
        semaffore_testhelpers::flag_set(
            format!("set{at}"),
            Vec::new(),
            (BTreeMap::new(), Queries::default()),
            "v".to_owned(),
            Arc::new(AtomicU64::new(0)),
        )
        .with_segments(BTreeMap::new(), Some(SegmentsHandle(Arc::clone(segments))))
    });
    registry.store(snapshot_of(sets.collect()));
}

/// Ticks the watcher until `spans` snapshot refresh spans have ended.
async fn watch_until(waiter: &ManualWaiter, passes: &Passes, ended: &SpanStatuses, spans: usize) {
    within_test_timeout("the snapshot refresh spans", async {
        while ended.ended().len() < spans {
            let next = waiter.waits().saturating_add(1);
            waiter.tick();
            while waiter.waits() < next {
                tokio::task::yield_now().await;
            }
            passes.idle().await;
        }
    })
    .await
    .unwrap();
}

/// The set of [`FIXED`] under a changed definition.
const REPLACED: &str = "  - {name: s, connection: a, mode: snapshot, version: {value: y}}\n";

#[derive(Clone, Copy)]
enum Turn {
    /// The store starts or stops answering that the set is of the wrong type.
    Wrong(bool),
    /// The watcher goes on until this many more spans have ended.
    Spans(usize),
    /// A content with this definition of the set is built (its sets that never loaded are read) and served.
    Reload(&'static str),
    /// As `Reload`, after a flag set that keeps the first content: a pass reads its set first.
    ReloadBeside(&'static str),
    /// As `Reload`, ahead of a flag set that keeps the first content.
    ReloadAhead(&'static str),
}

/// A content of the file that a reload made keeps the last class of a set that it takes, loaded or not (semaphore
/// `takeHolder`), until its own binding reads the set (`refreshHolders`); a set whose definition changed is a new one
/// (`carryOf`).
#[rstest]
#[case::loaded_set(false, vec![
    Turn::Wrong(true), Turn::Spans(1), Turn::Reload(FIXED), Turn::Spans(1),
], vec![true, false])]
#[case::set_that_never_loaded(true, vec![
    Turn::Spans(1), Turn::Reload(FIXED), Turn::Spans(1),
], vec![true, false])]
#[case::replaced_definition_of_a_set_that_never_loaded(true, vec![
    Turn::Spans(1), Turn::Reload(REPLACED), Turn::Spans(1),
], vec![true, true])]
#[case::set_that_the_reload_loads(true, vec![
    Turn::Spans(1), Turn::Wrong(false), Turn::Reload(FIXED), Turn::Wrong(true), Turn::Spans(1),
], vec![true, true])]
#[case::set_that_the_earlier_binding_loads(true, vec![
    Turn::Spans(1), Turn::Wrong(false), Turn::Spans(1), Turn::Wrong(true), Turn::Reload(FIXED), Turn::Spans(1),
], vec![true, false, true])]
// one read of the set in a pass serves both bindings (`takeRefresh`): the one that is first tells what is new to it,
// which is nothing for the earlier binding, and the other takes the outcome over and tells nothing
#[case::set_shared_with_the_earlier_binding_first(true, vec![
    Turn::Spans(1), Turn::Wrong(false), Turn::ReloadBeside(FIXED), Turn::Wrong(true), Turn::Spans(2),
], vec![true, false, false])]
#[case::set_shared_with_the_loading_binding_first(true, vec![
    Turn::Spans(1), Turn::Wrong(false), Turn::ReloadAhead(FIXED), Turn::Wrong(true), Turn::Spans(2),
], vec![true, true, false])]
#[tokio::test]
async fn a_reload_keeps_the_failure_told_of_a_set_it_takes(
    #[case] fails_from_the_start: bool,
    #[case] turns: Vec<Turn>,
    #[case] want: Vec<bool>,
) {
    let store = Arc::new(MemoryStore::new());
    let setup = set_up(&store);
    let registry = Arc::new(Registry::default());
    store.set_wrong_type(fails_from_the_start);
    let (earlier, failed) = loaded_content(&setup, FIXED).await;
    assert_eq!(failed, usize::from(fails_from_the_start));
    let earlier = Arc::new(earlier);
    publish(&registry, &[&earlier]);
    let statuses = SpanStatuses::of("snapshot refresh");
    let ended = statuses.clone();
    let waiter = Arc::new(ManualWaiter::new());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let watched = MetaWatch {
        connection: "a".to_owned(),
        registry: Arc::clone(&registry),
        on_pass: passes.hook(),
        tracer: Some(Arc::new(statuses)),
    };
    let task = tokio::spawn({
        let waiter = Arc::clone(&waiter);
        async move { run_meta_watch(watched, waiter.as_ref(), |_| Duration::ZERO, stopped).await }
    });
    let mut spans = 0_usize;
    for turn in turns {
        match turn {
            Turn::Wrong(wrong) => store.set_wrong_type(wrong),
            Turn::Spans(more) => {
                spans = spans.saturating_add(more);
                watch_until(&waiter, &passes, &ended, spans).await;
            }
            Turn::Reload(set) | Turn::ReloadBeside(set) | Turn::ReloadAhead(set) => {
                let text = [set, "  - {name: other, members: [zed]}\n"].concat();
                let (later, _) = loaded_content(&setup, &text).await;
                let later = Arc::new(later);
                match turn {
                    Turn::ReloadBeside(_) => publish(&registry, &[&earlier, &later]),
                    Turn::ReloadAhead(_) => publish(&registry, &[&later, &earlier]),
                    Turn::Reload(_) | Turn::Wrong(_) | Turn::Spans(_) => {
                        publish(&registry, &[&later]);
                    }
                }
            }
        }
    }
    stop.send(true).unwrap();
    task.await.unwrap();
    assert_eq!(ended.ended(), want);
}

const DECLARED_LOOKUP: &str =
    "  - {name: l, connection: a, mode: lookup, version: {key: ver, interval: 1s}}\n";

/// semaphore `refreshMeta` and `RefreshVersions`: a lookup segment that follows the metadata has the failed read as its
/// version, so every tick fails; one with a version of its own reads that, and its tick does not.
#[rstest]
#[case::a_following_lookup(FOLLOWING_LOOKUP, vec![true, true, false])]
#[case::a_lookup_with_a_version_of_its_own(DECLARED_LOOKUP, vec![false, false, false])]
#[tokio::test]
async fn the_version_check_span(#[case] segments: &str, #[case] want: Vec<bool>) {
    let store = Arc::new(MemoryStore::new());
    store.put_version("ver", "1");
    let built = content(&set_up(&store), segments).await;
    let statuses = SpanStatuses::of("version check");
    let ended = statuses.clone();
    let tracer: SharedTracer = Arc::new(statuses);
    for fails in [true, true, false] {
        if fails {
            apply(&store, &Do::FailMetaRead);
        }
        tick(&built, &tracer).await;
    }
    assert_eq!(ended.ended(), want);
}
