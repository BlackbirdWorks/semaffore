//! One state for each segment, shared by every flag set that lists its segments file (semaphore keeps it on the file
//! object: connection, key and content). Store commands are counted at the store.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use semaffore_core::poll::{MetaWatch, run_meta_watch};
use semaffore_core::segments::{
    Bindings, CallBound, ConnStates, FileId, Normalize, SegmentSetup, Segments, Store,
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
    // the snapshot has no version: every due time pulls it, and there are two due times in these ticks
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
