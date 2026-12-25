//! One state for each segment, shared by every flag set that lists its segments file (semaphore keeps it on the file
//! object: connection, key and content). Store commands are counted at the store.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use semaffore_core::poll::{MetaWatch, run_meta_watch};
use semaffore_core::segments::{
    Bindings, CallBound, ConnStates, FileId, MetaRead, Normalize, SdkMeta, SegmentSetup, Segments,
    Store, VersionSource,
};
use semaffore_core::state::{Registry, SegmentsHandle, Snapshot};
use semaffore_core::trace::Trace;
use semaffore_eval::Queries;
use semaffore_rules::{SegmentLookup, SegmentState};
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
        .map(|set| matches!(set.info().snapshots[0].source, VersionSource::Sdk { .. }))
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
