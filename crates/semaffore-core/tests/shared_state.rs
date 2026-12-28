//! One state for each segment, shared by every flag set that lists its segments file (semaphore keeps it on the file
//! object: connection, key and content). Store commands are counted at the store.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use semaffore_core::{
    Bindings, CallBound, ConnStates, Due, FileId, MetaRead, MetaWatch, Normalize, PassLines,
    Registry, SdkMeta, SegmentSetup, Segments, SegmentsHandle, Snapshot, Store, Trace,
    VersionSource, WriterHints, run_meta_watch,
};
use semaffore_eval::Queries;
use semaffore_rules::{SegmentLookup, SegmentState, SegmentStatus};
use semaffore_testhelpers::{ManualTicker, ManualWaiter, MemoryStore, Passes, refresh_held};
use tokio::sync::watch;

const FILE: &str = "segments:\n  - {name: held, connection: v, mode: lookup}\n  - {name: snap, connection: v, mode: snapshot}\n";
const SMALL: &str = "segments:\n  - {name: held, connection: v, mode: lookup, lru: {maxEntries: 1}}\n  - {name: snap, connection: v, mode: snapshot}\n";

struct Rig {
    store: Arc<MemoryStore>,
    clock: Arc<ManualTicker>,
    setup: SegmentSetup,
}

fn rig() -> Rig {
    let store = Arc::new(MemoryStore::new());
    store.put_set("semaphore:segment:{held}", &["alice", "bob"]);
    store.put_set("semaphore:segment:{snap}", &["carol"]);
    let clock = Arc::new(ManualTicker::default());
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: CallBound::default(),
        stores: BTreeMap::from([("v".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: Normalize::None,
    };
    Rig {
        store,
        clock,
        setup,
    }
}

/// The segments of one flag set that lists the file `yaml`, loaded as a build loads them.
async fn flag_set(setup: &SegmentSetup, yaml: &str) -> Arc<Segments> {
    let body = semaffore_testhelpers::segments_file(yaml);
    let doc = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
    let file = FileId::new("files", "beta.yaml", body.as_bytes());
    let built = setup
        .build(&doc.segments)
        .checked_by_object(setup, &[(file, doc)]);
    built.follow_meta().await;
    built.refresh().await;
    Arc::new(built)
}

async fn ask(segments: &Segments, name: &str, id: &str) -> SegmentState {
    let got = segments.prefetch_traced(&[(name, id)], &Trace::off()).await;
    got.state(name, Some(&serde_json::Value::String(id.to_owned())))
}

#[tokio::test]
async fn the_first_load_reads_the_store_once_however_many_flag_sets_list_the_file() {
    #[derive(Debug, PartialEq)]
    struct Read {
        sets: u64,
        meta: u64,
        members_held: usize,
        generations: usize,
    }
    struct Case {
        name: &'static str,
        flag_sets: usize,
    }
    for case in [
        Case {
            name: "one flag set",
            flag_sets: 1,
        },
        Case {
            name: "three flag sets",
            flag_sets: 3,
        },
    ] {
        let rig = rig();
        let mut sets = Vec::new();
        for _ in 0..case.flag_sets {
            let set = flag_set(&rig.setup, FILE).await;
            refresh_held(&set, None).await;
            sets.push(set);
        }
        let mut bindings = Bindings::default();
        for set in &sets {
            bindings.add(set);
            assert_eq!(
                ask(set, "held", "alice").await,
                SegmentState::Member,
                "{}",
                case.name
            );
            assert_eq!(
                ask(set, "snap", "carol").await,
                SegmentState::Member,
                "{}",
                case.name
            );
        }
        let got = Read {
            sets: rig.store.set_reads(),
            meta: rig.store.meta_calls(),
            members_held: bindings.held_members(),
            generations: sets
                .iter()
                .map(|set| set.member_generations())
                .max()
                .unwrap(),
        };
        // one read of the held set and one pull of the snapshot
        let want = Read {
            sets: 2,
            meta: 1,
            members_held: 3,
            generations: 1,
        };
        assert_eq!(got, want, "{}", case.name);
    }
}

#[tokio::test]
async fn a_refresh_reads_the_held_set_once_for_all_the_flag_sets() {
    let rig = rig();
    let mut sets = Vec::new();
    for _ in 0..3 {
        sets.push(flag_set(&rig.setup, FILE).await);
    }
    for (name, reads) in [("first round", 2), ("second round", 3), ("third round", 4)] {
        for set in &sets {
            refresh_held(set, None).await;
        }
        assert_eq!(rig.store.set_reads(), reads, "{name}");
        rig.clock.advance(Duration::from_secs(5));
    }
}

#[tokio::test]
async fn the_watcher_refreshes_a_shared_snapshot_once_at_each_due_time() {
    let rig = rig();
    let mut handles = Vec::new();
    for _ in 0..3 {
        handles.push(SegmentsHandle(flag_set(&rig.setup, FILE).await));
    }
    let flag_sets = handles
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
    registry.store(Snapshot::new(flag_sets));
    let waiter = Arc::new(ManualWaiter::default());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let watched = MetaWatch {
        connection: "v".to_owned(),
        registry,
        on_pass: passes.hook(),
        tracer: None,
    };
    let task = tokio::spawn({
        let waiter = Arc::clone(&waiter);
        async move { run_meta_watch(watched, waiter.as_ref(), |_| Duration::ZERO, stopped).await }
    });
    while waiter.waits() < 1 {
        tokio::task::yield_now().await;
    }
    let loaded = rig.store.set_reads();
    // the snapshot has no version: every due time pulls it, and these ticks have three due times
    for _ in 0..120 {
        let next = waiter.waits().saturating_add(1);
        waiter.tick();
        while waiter.waits() < next {
            tokio::task::yield_now().await;
        }
        passes.idle().await;
    }
    let pulls = rig.store.set_reads().saturating_sub(loaded);
    stop.send(true).unwrap();
    task.await.unwrap();
    assert_eq!(pulls, 3);
}

#[tokio::test]
async fn sharing_lasts_as_long_as_a_flag_set_names_the_segment_and_follows_the_definition() {
    let rig = rig();
    let first = flag_set(&rig.setup, FILE).await;
    let second = flag_set(&rig.setup, FILE).await;
    refresh_held(&first, None).await;
    // another limit is another definition: it holds nothing of the others, and they keep their held set
    let small = flag_set(&rig.setup, SMALL).await;
    refresh_held(&small, None).await;
    let before = rig.store.calls();
    drop(first);
    assert_eq!(ask(&second, "held", "bob").await, SegmentState::Member);
    assert_eq!(rig.store.calls(), before, "the held set stays");
    assert_eq!(ask(&small, "held", "bob").await, SegmentState::Member);
    assert_eq!(
        rig.store.calls(),
        before + 1,
        "too large to hold under its limit"
    );
    drop(second);
    let again = flag_set(&rig.setup, FILE).await;
    assert_eq!(ask(&again, "held", "alice").await, SegmentState::Member);
    assert_eq!(
        rig.store.calls(),
        before + 2,
        "nothing is held once the last flag set is gone"
    );
}

// the request path finds the state of its connection without a lock: many evaluations at once, of three flag sets on one
// connection, answer as one does, and the store is asked once for each id whatever the number of askers
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parallel_lookups_of_several_flag_sets_ask_the_store_once_for_each_id() {
    let rig = rig();
    let yaml = "segments:\n  - {name: held, connection: v, mode: lookup, lru: {hold: false}}\n";
    let mut sets = Vec::new();
    for _ in 0..3 {
        sets.push(flag_set(&rig.setup, yaml).await);
    }
    let before = rig.store.calls();
    let asked = [
        ("alice", SegmentState::Member),
        ("bob", SegmentState::Member),
        ("carol", SegmentState::NotMember),
        ("dave", SegmentState::NotMember),
    ];
    for round in ["cold", "cached"] {
        let start = Arc::new(tokio::sync::Barrier::new(48));
        let mut tasks = tokio::task::JoinSet::new();
        for (set, (id, want)) in (0..48).map(|at| (&sets[at % 3], asked[at / 3 % 4])) {
            let (set, start) = (Arc::clone(set), Arc::clone(&start));
            tasks.spawn(async move {
                start.wait().await;
                (id, ask(&set, "held", id).await, want)
            });
        }
        while let Some(done) = tasks.join_next().await {
            let (id, got, want) = done.unwrap();
            assert_eq!(got, want, "{round}: {id}");
        }
        assert_eq!(rig.store.calls() - before, 4, "{round}");
    }
}

const STATIC: &str = "segments:\n  - {name: held, members: [x]}\n  - {name: snap, members: [x]}\n";
const STATIC_HELD: &str = "segments:\n  - {name: held, members: [x]}\n";

/// The segments of one flag set that lists `files` in this order, each a key and its text.
async fn listing(setup: &SegmentSetup, files: &[(&str, &str)]) -> Arc<Segments> {
    let mut definitions = Vec::new();
    let mut read = Vec::new();
    for (key, yaml) in files {
        let body = semaffore_testhelpers::segments_file(yaml);
        let doc = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
        definitions.extend(doc.segments.iter().cloned());
        read.push((FileId::new("files", key, body.as_bytes()), doc));
    }
    let built = setup.build(&definitions).checked_by_object(setup, &read);
    built.follow_meta().await;
    built.refresh().await;
    Arc::new(built)
}

/// The holder and the watcher of the served flag sets, over several due times.
async fn served(sets: &[Arc<Segments>]) {
    for set in sets {
        refresh_held(set, None).await;
    }
    let flag_sets = sets
        .iter()
        .enumerate()
        .map(|(at, set)| {
            semaffore_testhelpers::flag_set(
                format!("set{at}"),
                Vec::new(),
                (BTreeMap::new(), Queries::default()),
                "v".to_owned(),
                Arc::new(AtomicU64::new(0)),
            )
            .with_segments(BTreeMap::new(), Some(SegmentsHandle(Arc::clone(set))))
        })
        .collect();
    let registry = Arc::new(Registry::new());
    registry.store(Snapshot::new(flag_sets));
    let waiter = Arc::new(ManualWaiter::default());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let watched = MetaWatch {
        connection: "v".to_owned(),
        registry,
        on_pass: passes.hook(),
        tracer: None,
    };
    let task = tokio::spawn({
        let waiter = Arc::clone(&waiter);
        async move { run_meta_watch(watched, waiter.as_ref(), |_| Duration::ZERO, stopped).await }
    });
    while waiter.waits() < 1 {
        tokio::task::yield_now().await;
    }
    for _ in 0..120 {
        let next = waiter.waits().saturating_add(1);
        waiter.tick();
        while waiter.waits() < next {
            tokio::task::yield_now().await;
        }
        passes.idle().await;
    }
    stop.send(true).unwrap();
    task.await.unwrap();
}

/// What the store was asked, and what the flag sets hold.
#[derive(Debug, Default, PartialEq, Eq)]
struct Work {
    calls: u64,
    set_reads: u64,
    meta: u64,
    checked: (bool, bool),
    bindings: usize,
    members_held: usize,
}

fn work(rig: &Rig, sets: &[Arc<Segments>]) -> Work {
    let mut bindings = Bindings::default();
    for set in sets {
        bindings.add(set);
    }
    let plans = rig.store.init_plans();
    Work {
        calls: rig.store.calls(),
        set_reads: rig.store.set_reads(),
        meta: rig.store.meta_calls(),
        // whether the key of the lookup segment and of the snapshot were ever checked
        checked: (
            plans
                .iter()
                .any(|plan| format!("{plan:?}").contains("{held}")),
            plans
                .iter()
                .any(|plan| format!("{plan:?}").contains("{snap}")),
        ),
        bindings: bindings.live(),
        members_held: bindings.held_members(),
    }
}

async fn work_of(flag_sets: &[&[(&str, &str)]], down: bool) -> Work {
    let rig = rig();
    rig.store.script_init([]);
    rig.store.set_down(down);
    let mut sets = Vec::new();
    for files in flag_sets {
        sets.push(listing(&rig.setup, files).await);
    }
    served(&sets).await;
    work(&rig, &sets)
}

#[tokio::test]
async fn a_skipped_definition_is_no_work_of_the_store() {
    let skips: &[(&str, &str)] = &[("a.yaml", STATIC), ("b.yaml", FILE)];
    let skips_held: &[(&str, &str)] = &[("a.yaml", STATIC_HELD), ("b.yaml", FILE)];
    let keeps: &[(&str, &str)] = &[("b.yaml", FILE)];
    for down in [false, true] {
        assert_eq!(
            work_of(&[skips], down).await,
            Work::default(),
            "down {down}"
        );
    }
    let alone = work_of(&[keeps], false).await;
    assert_eq!(alone.members_held, 3);
    for (name, flag_sets) in [
        ("the keeper is built last", [skips, keeps]),
        ("the keeper is built first", [keeps, skips]),
    ] {
        assert_eq!(work_of(&flag_sets, false).await, alone, "{name}");
    }
    // one name of the two is kept: nothing of the other
    let one = work_of(&[skips_held], false).await;
    assert_eq!(
        (one.checked, one.members_held),
        ((false, true), 1),
        "{one:?}"
    );
}

#[tokio::test]
async fn a_definition_is_loaded_when_it_becomes_kept_and_left_when_it_is_skipped_again() {
    let rig = rig();
    rig.store.script_init([]);
    let skips: &[(&str, &str)] = &[("a.yaml", STATIC), ("b.yaml", FILE)];
    let keeps: &[(&str, &str)] = &[("b.yaml", FILE)];
    // a second holder of the file that keeps none of it: the binding lives through every step
    let other = listing(&rig.setup, skips).await;
    let mut reads = 0;
    for (name, files, loads, held) in [
        ("skipped", skips, 0, 0),
        ("kept", keeps, 2, 3),
        ("skipped again", skips, 0, 0),
        ("kept again", keeps, 2, 3),
    ] {
        let set = listing(&rig.setup, files).await;
        refresh_held(&set, None).await;
        reads += loads;
        assert_eq!(rig.store.set_reads(), reads, "{name}");
        assert_eq!(work(&rig, &[Arc::clone(&set)]).members_held, held, "{name}");
        let want = if loads > 0 {
            SegmentState::Member
        } else {
            SegmentState::NotMember
        };
        assert_eq!(ask(&set, "held", "alice").await, want, "{name}");
        drop(set);
        let before = rig.store.calls();
        served(std::slice::from_ref(&other)).await;
        assert_eq!(rig.store.calls(), before, "{name}: left alone");
    }
}

#[tokio::test]
async fn a_name_that_a_second_flag_set_keeps_is_checked_at_the_store() {
    let rig = rig();
    rig.store.script_init([]);
    let first = listing(&rig.setup, &[("a.yaml", STATIC_HELD), ("b.yaml", FILE)]).await;
    served(std::slice::from_ref(&first)).await;
    assert_eq!(work(&rig, &[]).checked, (false, true));
    let second = listing(&rig.setup, &[("b.yaml", FILE)]).await;
    served(&[first, second]).await;
    assert_eq!(work(&rig, &[]).checked, (true, true));
}

// `/info` tells the writer's metadata of the definition a flag set took, never that of one it skipped
#[tokio::test]
async fn the_metadata_of_a_skipped_definition_is_not_told() {
    let mut rig = rig();
    let other = Arc::new(MemoryStore::new());
    other.put_set("semaphore:segment:{snap}", &["dave"]);
    other.put_meta(
        "semaphore:segment:{snap}:meta",
        MetaRead::Found(SdkMeta {
            version: Some(7),
            updated_at: None,
            members: None,
            pending: false,
            writer: WriterHints::default(),
        }),
    );
    let shared: Arc<dyn Store> = other;
    rig.setup.stores.insert("w".to_owned(), shared);
    let ours = "segments:\n  - {name: snap, connection: v, mode: snapshot}\n";
    let theirs = "segments:\n  - {name: snap, connection: w, mode: snapshot}\n";
    let keeps = listing(&rig.setup, &[("y.yaml", theirs)]).await;
    let skips = listing(&rig.setup, &[("x.yaml", ours), ("y.yaml", theirs)]).await;
    let sources: Vec<bool> = [&keeps, &skips]
        .iter()
        .map(|set| matches!(set.info().snapshots[0].source, VersionSource::Sdk))
        .collect();
    assert_eq!(sources, [true, false]);
}

// a skipped snapshot beside a kept one of the same file: the due times of the kept one do not read it
#[tokio::test]
async fn a_skipped_snapshot_is_not_pulled_with_the_others_of_its_file() {
    let two = "segments:\n  - {name: held, connection: v, mode: snapshot}\n  - {name: snap, connection: v, mode: snapshot}\n";
    let one = "segments:\n  - {name: snap, connection: v, mode: snapshot}\n";
    let alone = work_of(&[&[("b.yaml", one)]], false).await;
    let beside = work_of(&[&[("a.yaml", STATIC_HELD), ("b.yaml", two)]], false).await;
    assert_eq!(
        (beside.set_reads, beside.members_held),
        (alone.set_reads, 1)
    );
}

// a request can be the last holder of a flag set's segments, so their drop releases nothing and takes no lock: the
// watcher releases what no flag set holds any more
#[tokio::test]
async fn what_the_last_holder_of_a_segment_leaves_is_released_by_the_watcher() {
    let rig = rig();
    // lists the file and keeps neither of its names, so the binding outlives the holder
    let keeper = listing(&rig.setup, &[("a.yaml", STATIC), ("b.yaml", FILE)]).await;
    let holder = listing(&rig.setup, &[("b.yaml", FILE)]).await;
    refresh_held(&holder, None).await;
    let kept = [keeper];
    assert_eq!(work(&rig, &kept).members_held, 3, "held");
    drop(holder);
    assert_eq!(work(&rig, &kept).members_held, 3, "the drop does no work");
    served(&kept).await;
    assert_eq!(work(&rig, &kept).members_held, 0, "after the watcher");
}

#[test]
fn holders_that_go_at_the_same_time_leave_nothing_behind() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let rig = rig();
    let kept = [runtime.block_on(listing(&rig.setup, &[("a.yaml", STATIC), ("b.yaml", FILE)]))];
    for round in 0..200 {
        let holders: Vec<_> = runtime.block_on(async {
            let mut holders = Vec::new();
            for _ in 0..2 {
                let holder = listing(&rig.setup, &[("b.yaml", FILE)]).await;
                refresh_held(&holder, None).await;
                holders.push(holder);
            }
            holders
        });
        let start = std::sync::Barrier::new(holders.len());
        std::thread::scope(|scope| {
            for holder in holders {
                let start = &start;
                scope.spawn(move || {
                    start.wait();
                    drop(holder);
                });
            }
        });
        runtime.block_on(served(&kept));
        assert_eq!(work(&rig, &kept).members_held, 0, "round {round}");
    }
}

#[tokio::test]
async fn flag_sets_that_become_ready_at_once_load_a_shared_snapshot_once() {
    struct Case {
        name: &'static str,
        down: bool,
        failed: usize,
    }
    for case in [
        Case {
            name: "the store answers",
            down: false,
            failed: 0,
        },
        Case {
            name: "the store fails, and both are told",
            down: true,
            failed: 1,
        },
    ] {
        let rig = rig();
        let body = semaffore_testhelpers::segments_file(
            "segments:\n  - {name: snap, connection: v, mode: snapshot}\n",
        );
        let doc = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
        let files = [(FileId::new("files", "beta.yaml", body.as_bytes()), doc)];
        let build = || {
            rig.setup
                .build(&files[0].1.segments)
                .checked_by_object(&rig.setup, &files)
        };
        let (first, second) = (build(), build());
        // as a build does: the metadata is read first; the store fails for the sets only
        first.follow_meta().await;
        second.follow_meta().await;
        rig.store.set_down(case.down);
        let failed = tokio::join!(first.refresh(), second.refresh());
        assert_eq!(rig.store.set_reads(), 1, "{}", case.name);
        assert_eq!(failed, (case.failed, case.failed), "{}", case.name);
        // the failure of the first load is not kept: a later pass reads again
        rig.store.set_down(false);
        assert_eq!(second.refresh().await, 0, "{}", case.name);
        assert_eq!(
            rig.store.set_reads(),
            u64::from(case.down).saturating_add(1),
            "{}",
            case.name
        );
        assert_eq!(
            ask(&first, "snap", "carol").await,
            SegmentState::Member,
            "{}",
            case.name
        );
    }
}

#[tokio::test]
async fn a_refresh_between_two_flag_sets_does_not_count_a_shared_segment_twice() {
    struct Case {
        name: &'static str,
        then: &'static [&'static str],
        dave: SegmentState,
    }
    for case in [
        Case {
            name: "the same members are read",
            then: &["carol"],
            dave: SegmentState::NotMember,
        },
        Case {
            name: "other members are read",
            then: &["carol", "dave"],
            dave: SegmentState::Member,
        },
    ] {
        let rig = rig();
        let first = flag_set(&rig.setup, FILE).await;
        let second = flag_set(&rig.setup, FILE).await;
        refresh_held(&first, None).await;
        let mut bindings = Bindings::default();
        bindings.add(&first);
        rig.store.put_set("semaphore:segment:{snap}", case.then);
        let mut lines = PassLines::default();
        first
            .watch_pass_lines("v", Due::ALL, None, &mut lines)
            .await;
        refresh_held(&first, None).await;
        assert_eq!(
            ask(&second, "snap", "dave").await,
            case.dave,
            "{}",
            case.name
        );
        bindings.add(&second);
        assert_eq!(bindings.held_members(), 3, "{}", case.name);
    }
}

/// A segments file that changed hands the unchanged set on to its new content: flag sets that hold the old and the
/// new content at once hold its members once.
#[tokio::test]
async fn a_set_that_old_and_new_content_of_a_file_share_is_counted_once() {
    let rig = rig();
    let before = "segments:\n  - {name: snap, connection: v, mode: snapshot}\n";
    let after =
        "segments:\n  - {name: snap, connection: v, mode: snapshot}\n  - {name: s, members: [x]}\n";
    let old = flag_set(&rig.setup, before).await;
    let new = flag_set(&rig.setup, after).await;
    let mut bindings = Bindings::default();
    bindings.add(&old);
    bindings.add(&new);
    assert_eq!(bindings.held_members(), 1);
}

#[tokio::test]
async fn the_written_members_of_a_skipped_definition_are_not_held() {
    let rig = rig();
    let kept = "segments:\n  - {name: held, members: [x]}\n";
    let skipped = "segments:\n  - {name: held, members: [y, z]}\n";
    let files: &[(&str, &str)] = &[("a.yaml", kept), ("b.yaml", skipped)];
    let first = listing(&rig.setup, files).await;
    let second = listing(&rig.setup, files).await;
    let held = |sets: &[&Arc<Segments>]| Bindings::static_members(sets.iter().map(AsRef::as_ref));
    assert_eq!(held(&[&first, &second]), 1, "one copy of what is kept");
    let third = listing(&rig.setup, &files[1..]).await;
    assert_eq!(held(&[&first, &second, &third]), 3, "kept by one, loaded");
    assert_eq!(ask(&third, "held", "z").await, SegmentState::Member);
    drop(third);
    assert_eq!(held(&[&first, &second]), 1, "gone with its last holder");
}

/// The snapshot a registry holds when `sets` are the flag sets served.
fn serving(sets: &[&Arc<Segments>]) -> Snapshot {
    let flag_sets = sets
        .iter()
        .enumerate()
        .map(|(at, set)| {
            semaffore_testhelpers::flag_set(
                format!("set{at}"),
                Vec::new(),
                (BTreeMap::new(), Queries::default()),
                "v".to_owned(),
                Arc::new(AtomicU64::new(0)),
            )
            .with_segments(BTreeMap::new(), Some(SegmentsHandle(Arc::clone(set))))
        })
        .collect();
    Snapshot::new(flag_sets)
}

#[tokio::test]
async fn a_segment_that_is_taken_again_is_told_of_the_same_failure_again() {
    let rig = rig();
    rig.store.set_wrong_type(true);
    let logs = semaffore_testhelpers::capture_logs();
    let kept = listing(&rig.setup, &[("a.yaml", STATIC), ("b.yaml", FILE)]).await;
    // one watcher for the whole row, as the relay has one for each connection
    let registry = Arc::new(Registry::new());
    let waiter = Arc::new(ManualWaiter::default());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let watched = MetaWatch {
        connection: "v".to_owned(),
        registry: Arc::clone(&registry),
        on_pass: passes.hook(),
        tracer: None,
    };
    let task = tokio::spawn({
        let waiter = Arc::clone(&waiter);
        async move { run_meta_watch(watched, waiter.as_ref(), |_| Duration::ZERO, stopped).await }
    });
    while waiter.waits() < 1 {
        tokio::task::yield_now().await;
    }
    for (name, told) in [("first holder", 1), ("after the release", 2)] {
        let holder = listing(&rig.setup, &[("b.yaml", FILE)]).await;
        for served in [serving(&[&kept, &holder]), serving(&[&kept])] {
            registry.store(served);
            for _ in 0..120 {
                let next = waiter.waits().saturating_add(1);
                waiter.tick();
                while waiter.waits() < next {
                    tokio::task::yield_now().await;
                }
                passes.idle().await;
            }
        }
        assert_eq!(
            logs.lines_with("a segment could not be refreshed"),
            told,
            "{name}: {}",
            logs.text()
        );
        drop(holder);
    }
    stop.send(true).unwrap();
    task.await.unwrap();
}

// the watcher releases while its own pass still reads: what that read brings in is released at a later tick
#[tokio::test]
async fn a_snapshot_released_while_it_is_read_is_released_again() {
    let rig = rig();
    let kept = listing(&rig.setup, &[("a.yaml", STATIC), ("b.yaml", FILE)]).await;
    let holder = listing(&rig.setup, &[("b.yaml", FILE)]).await;
    let registry = Arc::new(Registry::new());
    registry.store(serving(&[&kept, &holder]));
    let waiter = Arc::new(ManualWaiter::default());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let watched = MetaWatch {
        connection: "v".to_owned(),
        registry: Arc::clone(&registry),
        on_pass: passes.hook(),
        tracer: None,
    };
    let task = tokio::spawn({
        let waiter = Arc::clone(&waiter);
        async move { run_meta_watch(watched, waiter.as_ref(), |_| Duration::ZERO, stopped).await }
    });
    while waiter.waits() < 1 {
        tokio::task::yield_now().await;
    }
    let loaded = rig.store.set_reads();
    rig.store.hold_back();
    let tick = async || {
        let next = waiter.waits().saturating_add(1);
        waiter.tick();
        while waiter.waits() < next {
            tokio::task::yield_now().await;
        }
    };
    while rig.store.set_reads() == loaded {
        tick().await;
    }
    registry.store(serving(&[&kept]));
    drop(holder);
    tick().await;
    rig.store.let_go();
    passes.idle().await;
    tick().await;
    stop.send(true).unwrap();
    task.await.unwrap();
    assert_eq!(work(&rig, &[kept]).members_held, 0);
}

// a build that finds its connection being read does not read the metadata; a later build of the same file does
#[tokio::test]
async fn a_first_metadata_read_that_was_skipped_is_done_by_a_later_build() {
    let rig = rig();
    let first = flag_set(&rig.setup, FILE).await;
    let loaded = rig.store.set_reads();
    rig.store.hold_back();
    let reader = tokio::spawn({
        let first = Arc::clone(&first);
        async move {
            let mut lines = PassLines::default();
            first
                .watch_pass_lines("v", Due::ALL, None, &mut lines)
                .await
        }
    });
    while rig.store.set_reads() == loaded {
        tokio::task::yield_now().await;
    }
    let build = |setup: &SegmentSetup| {
        let body = semaffore_testhelpers::segments_file(SMALL);
        let doc = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
        let file = FileId::new("files", "other.yaml", body.as_bytes());
        setup
            .build(&doc.segments)
            .checked_by_object(setup, &[(file, doc)])
    };
    let skipped = build(&rig.setup);
    let before = rig.store.meta_calls();
    skipped.follow_meta().await;
    assert_eq!(
        rig.store.meta_calls(),
        before,
        "the connection is being read"
    );
    rig.store.let_go();
    reader.await.unwrap();
    let before = rig.store.meta_calls();
    build(&rig.setup).follow_meta().await;
    assert_eq!(rig.store.meta_calls(), before + 1);
}

// a snapshot that a flag set takes while the watcher waits for the versions was not asked about: that pass leaves it
#[tokio::test]
async fn a_snapshot_taken_while_the_versions_are_read_is_not_marked_failed() {
    const VERSIONED: &str = "segments:\n  - {name: one, connection: v, mode: snapshot, version: {key: \"ver:one\", interval: 1s}}\n  - {name: two, connection: v, mode: snapshot, version: {key: \"ver:two\", interval: 1s}}\n";
    const OTHER: &str = "segments:\n  - {name: two, members: [dave]}\n";
    let rig = rig();
    rig.store.put_set("semaphore:segment:{one}", &["carol"]);
    rig.store.put_set("semaphore:segment:{two}", &["carol"]);
    let first = listing(&rig.setup, &[("a.yaml", OTHER), ("b.yaml", VERSIONED)]).await;
    let registry = Arc::new(Registry::new());
    registry.store(serving(&[&first]));
    let waiter = Arc::new(ManualWaiter::default());
    let passes = Arc::new(Passes::default());
    let (stop, stopped) = watch::channel(false);
    let watched = MetaWatch {
        connection: "v".to_owned(),
        registry,
        on_pass: passes.hook(),
        tracer: None,
    };
    let task = tokio::spawn({
        let waiter = Arc::clone(&waiter);
        async move { run_meta_watch(watched, waiter.as_ref(), |_| Duration::ZERO, stopped).await }
    });
    while waiter.waits() < 1 {
        tokio::task::yield_now().await;
    }
    let asked = rig.store.watched().len();
    rig.store.hold_watch();
    while rig.store.watched().len() == asked {
        let next = waiter.waits().saturating_add(1);
        waiter.tick();
        while waiter.waits() < next && rig.store.watched().len() == asked {
            tokio::task::yield_now().await;
        }
    }
    let second = listing(&rig.setup, &[("b.yaml", VERSIONED)]).await;
    rig.store.let_watch_go();
    passes.idle().await;
    let got = second
        .prefetch_traced(&[("two", "carol")], &Trace::off())
        .await;
    let carol = serde_json::Value::String("carol".to_owned());
    let answer = got.answer("two", Some(&carol));
    assert_eq!(
        (answer.state, answer.status),
        (SegmentState::Member, SegmentStatus::Healthy)
    );
    stop.send(true).unwrap();
    task.await.unwrap();
}

// a connection that is being read does not hide the failure of the read of another one
#[tokio::test]
async fn a_failed_first_metadata_read_is_counted_besides_a_skipped_one() {
    const TWO: &str = "segments:\n  - {name: more, connection: v, mode: lookup}\n  - {name: far, connection: w, mode: lookup}\n";
    let mut rig = rig();
    let down = Arc::new(MemoryStore::new());
    down.set_down(true);
    let shared: Arc<dyn Store> = down;
    rig.setup.stores.insert("w".to_owned(), shared);
    let first = flag_set(&rig.setup, FILE).await;
    let loaded = rig.store.set_reads();
    rig.store.hold_back();
    let reader = tokio::spawn(async move {
        let mut lines = PassLines::default();
        first
            .watch_pass_lines("v", Due::ALL, None, &mut lines)
            .await
    });
    while rig.store.set_reads() == loaded {
        tokio::task::yield_now().await;
    }
    let body = semaffore_testhelpers::segments_file(TWO);
    let doc = Arc::new(semaffore_testhelpers::segments_document(&body).unwrap());
    let file = FileId::new("files", "two.yaml", body.as_bytes());
    let second = rig
        .setup
        .build(&doc.segments)
        .checked_by_object(&rig.setup, &[(file, doc)]);
    let unread = second.follow_meta().await;
    rig.store.let_go();
    reader.await.unwrap();
    assert_eq!(unread, 1);
}

#[tokio::test]
async fn a_segment_that_is_taken_again_is_told_of_what_its_metadata_says_again() {
    struct Case {
        name: &'static str,
        meta: MetaRead,
        line: &'static str,
    }
    let other_mode = MetaRead::Found(SdkMeta {
        version: Some(1),
        updated_at: Some("2026-12-20T10:00:00Z".to_owned()),
        members: Some(1),
        pending: false,
        writer: WriterHints {
            mode: Some("snapshot".to_owned()),
            ..WriterHints::default()
        },
    });
    for case in [
        Case {
            name: "an unsupported format",
            meta: MetaRead::Unsupported(Some(2), false),
            line: "a segment uses an unsupported metadata format",
        },
        Case {
            name: "a writer setting that differs",
            meta: other_mode,
            line: "a segment writer setting differs from the relay configuration",
        },
    ] {
        let rig = rig();
        rig.store
            .put_meta("semaphore:segment:{held}:meta", case.meta);
        let logs = semaffore_testhelpers::capture_logs();
        let kept = listing(&rig.setup, &[("a.yaml", STATIC), ("b.yaml", FILE)]).await;
        let registry = Arc::new(Registry::new());
        let waiter = Arc::new(ManualWaiter::default());
        let passes = Arc::new(Passes::default());
        let (stop, stopped) = watch::channel(false);
        let watched = MetaWatch {
            connection: "v".to_owned(),
            registry: Arc::clone(&registry),
            on_pass: passes.hook(),
            tracer: None,
        };
        let task = tokio::spawn({
            let waiter = Arc::clone(&waiter);
            async move {
                run_meta_watch(watched, waiter.as_ref(), |_| Duration::ZERO, stopped).await;
            }
        });
        while waiter.waits() < 1 {
            tokio::task::yield_now().await;
        }
        for (holding, told) in [("first holder", 1), ("after the release", 2)] {
            let holder = listing(&rig.setup, &[("b.yaml", FILE)]).await;
            for served in [serving(&[&kept, &holder]), serving(&[&kept])] {
                registry.store(served);
                for _ in 0..120 {
                    let next = waiter.waits().saturating_add(1);
                    waiter.tick();
                    while waiter.waits() < next {
                        tokio::task::yield_now().await;
                    }
                    passes.idle().await;
                }
            }
            assert_eq!(
                logs.lines_with(case.line),
                told,
                "{}, {holding}: {}",
                case.name,
                logs.text()
            );
            drop(holder);
        }
        stop.send(true).unwrap();
        task.await.unwrap();
    }
}

const NEXT: &str = "segments:\n  - {name: held, connection: v, mode: lookup}\n  - {name: snap, connection: v, mode: snapshot}\n# next\n";

// a new content of a segments file whose definition of a name no flag set takes any more (an earlier file defines it)
// kept the state of the one before: it is released as soon as no flag set holds a segment that shares it
#[tokio::test]
async fn what_a_new_content_kept_and_no_flag_set_takes_is_released() {
    for watched_while_held in [false, true] {
        let rig = rig();
        rig.store.script_init([]);
        let first = listing(&rig.setup, &[("b.yaml", FILE)]).await;
        refresh_held(&first, None).await;
        let next = listing(&rig.setup, &[("a.yaml", STATIC_HELD), ("b.yaml", NEXT)]).await;
        let kept = [next];
        if watched_while_held {
            served(&[Arc::clone(&kept[0]), Arc::clone(&first)]).await;
            assert_eq!(
                work(&rig, &[Arc::clone(&first)]).members_held,
                3,
                "while held"
            );
        }
        drop(first);
        served(&kept).await;
        assert_eq!(
            work(&rig, &kept).members_held,
            1,
            "the snapshot alone, watched while held: {watched_while_held}"
        );
    }
}

// semaphore `carryOf`: a new content of a segments file keeps the set of a snapshot definition that is unchanged, the
// interval of its version aside
#[tokio::test]
async fn a_new_content_of_a_segments_file_loads_only_the_snapshots_that_changed() {
    const SLOW: &str = "segments:\n  - {name: snap, connection: v, mode: snapshot, version: {key: ver, interval: 45s}}\n";
    let cases = [
        ("another segment changed", FILE, SMALL, 0),
        (
            "only the version interval changed",
            SLOW,
            "segments:\n  - {name: snap, connection: v, mode: snapshot, version: {key: ver, interval: 50s}}\n",
            0,
        ),
        (
            "the definition changed",
            FILE,
            "segments:\n  - {name: snap, connection: v, mode: snapshot, missingKey: unknown}\n",
            1,
        ),
    ];
    for (name, earlier, next, loads) in cases {
        let rig = rig();
        let first = listing(&rig.setup, &[("b.yaml", earlier)]).await;
        let before = rig.store.set_reads();
        let second = listing(&rig.setup, &[("b.yaml", next)]).await;
        assert_eq!(rig.store.set_reads() - before, loads, "{name}");
        drop(first);
        assert_eq!(
            ask(&second, "snap", "carol").await,
            SegmentState::Member,
            "{name}"
        );
    }
}

// the set that a new content kept for a definition which no flag set takes is released as any other
#[tokio::test]
async fn a_snapshot_set_that_a_new_content_kept_and_no_flag_set_takes_is_released() {
    let rig = rig();
    rig.store.script_init([]);
    let first = listing(&rig.setup, &[("b.yaml", FILE)]).await;
    let kept = [listing(&rig.setup, &[("a.yaml", STATIC), ("b.yaml", NEXT)]).await];
    drop(first);
    served(&kept).await;
    assert_eq!(work(&rig, &kept).members_held, 0);
}
