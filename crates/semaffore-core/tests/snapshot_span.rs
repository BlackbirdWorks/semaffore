//! The status of the `segments snapshot refresh` span: an error for a failure that is new, not for one that repeats
//! (semaphore `refreshHolders` and `refreshMeta`, `endSpan`).

#![cfg(test)]

use rstest::rstest;
use semaffore_core::{
    Attr, CallBound, Component, ConnStates, Due, FileId, MetaRead, MetaWatch, PassLines, Registry,
    SegmentSetup, Segments, SegmentsHandle, ServerStart, SharedTracer, Snapshot, Span, SpanEnd,
    Store, Trace, Tracer, run_meta_watch,
};
use semaffore_eval::Queries;
use semaffore_testhelpers::{ManualTicker, ManualWaiter, MemoryStore, Passes, within_test_timeout};
use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;

/// The status of every snapshot refresh span, in the order they ended: true for an error.
#[derive(Default)]
struct Statuses(Arc<Mutex<Vec<bool>>>);

struct Recorded {
    into: Option<Arc<Mutex<Vec<bool>>>>,
    failed: bool,
}

impl Tracer for Statuses {
    fn trusted_caller(&self) -> bool {
        false
    }

    fn skips(&self, _: &str) -> bool {
        false
    }

    fn server(&self, _: &ServerStart<'_>) -> Box<dyn Span> {
        self.background(Component::Segments, "server")
    }

    fn background(&self, _: Component, operation: &str) -> Box<dyn Span> {
        Box::new(Recorded {
            into: (operation == "snapshot refresh").then(|| Arc::clone(&self.0)),
            failed: false,
        })
    }
}

impl Span for Recorded {
    fn finish(&mut self, _: SpanEnd) {}

    fn trace(&self) -> Trace {
        Trace::off()
    }

    fn set(&mut self, _: &'static str, _: Attr) {}

    fn fail(&mut self, _: &str) {
        self.failed = true;
    }

    fn ok(&mut self) {}
}

impl Drop for Recorded {
    fn drop(&mut self) {
        if let Some(into) = &self.into {
            into.lock().unwrap().push(self.failed);
        }
    }
}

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
#[case::newly_malformed_metadata([FIXED, FOLLOWING_LOOKUP].concat(), vec![
    (vec![Do::Meta(LOOKUP_META, Some(MetaRead::Bad))], true),
    (vec![], false),
    (vec![Do::Meta(LOOKUP_META, None)], false),
    (vec![Do::Meta(LOOKUP_META, Some(MetaRead::Bad))], true),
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
    let statuses = Statuses::default();
    let ended = Arc::clone(&statuses.0);
    let tracer: SharedTracer = Arc::new(statuses);
    for (steps, _) in &ticks {
        for step in steps {
            apply(&store, step);
        }
        tick(&built, &tracer).await;
    }
    let want: Vec<bool> = ticks.iter().map(|(_, failed)| *failed).collect();
    assert_eq!(*ended.lock().unwrap(), want);
}

/// Publishes the segments as those of the one flag set that is served.
fn publish(registry: &Registry, segments: &Arc<Segments>) {
    let set = semaffore_testhelpers::flag_set(
        "set".to_owned(),
        Vec::new(),
        (BTreeMap::new(), Queries::default()),
        "v".to_owned(),
        Arc::new(AtomicU64::new(0)),
    )
    .with_segments(BTreeMap::new(), Some(SegmentsHandle(Arc::clone(segments))));
    registry.store(Snapshot::new(vec![set]));
}

/// Ticks the watcher until `spans` snapshot refresh spans have ended.
async fn watch_until(
    waiter: &ManualWaiter,
    passes: &Passes,
    ended: &Mutex<Vec<bool>>,
    spans: usize,
) {
    within_test_timeout("the snapshot refresh spans", async {
        while ended.lock().unwrap().len() < spans {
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

/// A content of the file that a reload made keeps the last class of a set that it takes, loaded or not (semaphore
/// `takeHolder`); a set whose definition changed is a new one (`carryOf`).
#[rstest]
#[case::loaded_set(false, FIXED, [true, false])]
#[case::set_that_never_loaded(true, FIXED, [true, false])]
#[case::replaced_definition_of_a_set_that_never_loaded(true, REPLACED, [true, true])]
#[tokio::test]
async fn a_reload_keeps_the_failure_told_of_a_set_it_takes(
    #[case] fails_from_the_start: bool,
    #[case] reloaded: &str,
    #[case] want: [bool; 2],
) {
    let store = Arc::new(MemoryStore::new());
    let setup = set_up(&store);
    let registry = Arc::new(Registry::new());
    store.set_wrong_type(fails_from_the_start);
    let (earlier, failed) = loaded_content(&setup, FIXED).await;
    assert_eq!(failed, usize::from(fails_from_the_start));
    let earlier = Arc::new(earlier);
    publish(&registry, &earlier);
    let statuses = Statuses::default();
    let ended = Arc::clone(&statuses.0);
    store.set_wrong_type(true);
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
    watch_until(&waiter, &passes, &ended, 1).await;
    let (later, _) = loaded_content(
        &setup,
        &[reloaded, "  - {name: other, members: [zed]}\n"].concat(),
    )
    .await;
    publish(&registry, &Arc::new(later));
    watch_until(&waiter, &passes, &ended, 2).await;
    stop.send(true).unwrap();
    task.await.unwrap();
    assert_eq!(*ended.lock().unwrap(), want);
}
