//! The metadata watcher: one task for each connection reads the metadata of the segment writer off the flag pass
//! (semaphore `segmentruntime` poll of a binding, `valkeysegment` `RefreshMeta`), one call for each binding (the
//! segments of one flag set), with the state of the connection shared by all flag sets.

#![cfg(test)]

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use semaffore_config::SegmentsDocument;
use semaffore_core::poll::run_meta_watch;
use semaffore_core::segments::{
    Command, ConnStates, MetaRead, Reply, SdkMeta, SegmentSetup, Store, StoreError,
};
use semaffore_core::source::BoxFuture;
use semaffore_core::state::{FlagSetState, Registry, SegmentsHandle, Snapshot};
use semaffore_eval::Queries;
use semaffore_testhelpers::{ManualTicker, ManualWaiter, MemoryStore, capture_logs};
use tokio::sync::watch;

const ONE: &str = "segments:\n  - {name: sa, connection: a, mode: snapshot}\n";
const ONE_B: &str = "segments:\n  - {name: sb, connection: b, mode: snapshot}\n";

fn announced(version: i64) -> MetaRead {
    MetaRead::Found(SdkMeta {
        version: Some(version),
        updated_at: Some("2026-12-20T10:00:00Z".to_owned()),
        members: Some(1),
        pending: false,
    })
}

fn key_of(name: &str) -> String {
    semaffore_core::segments::meta_key("", name)
}

/// A store whose metadata read never answers.
struct Hangs;

impl Store for Hangs {
    fn round_trip<'a>(
        &'a self,
        _: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async { Err(StoreError::Unavailable) })
    }

    fn members<'a>(
        &'a self,
        _: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn metadata<'a>(&'a self, _: &'a [String]) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(std::future::pending())
    }

    fn version<'a>(&'a self, _: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Ok(None) })
    }
}

fn setup(stores: &[(&str, Arc<dyn Store>)], states: ConnStates) -> SegmentSetup {
    SegmentSetup {
        states,
        stores: stores
            .iter()
            .map(|(name, store)| ((*name).to_owned(), Arc::clone(store)))
            .collect::<BTreeMap<_, _>>(),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
    }
}

/// A registry whose flag sets each hold the segments of one document.
fn registry(setup: &SegmentSetup, documents: &[&str]) -> (Arc<Registry>, Vec<SegmentsHandle>) {
    let handles: Vec<SegmentsHandle> = documents
        .iter()
        .map(|yaml| {
            let doc = SegmentsDocument::from_yaml(yaml).unwrap();
            SegmentsHandle(Arc::new(setup.build(&doc.segments)))
        })
        .collect();
    let sets = handles
        .iter()
        .enumerate()
        .map(|(at, handle)| {
            FlagSetState::new(
                format!("set{at}"),
                Vec::new(),
                BTreeMap::new(),
                Queries::default(),
                "v".to_owned(),
                Arc::new(AtomicU64::new(0)),
            )
            .with_segments(BTreeMap::new(), Some(handle.clone()))
        })
        .collect();
    let registry = Arc::new(Registry::new());
    registry.store(Snapshot::new(sets));
    (registry, handles)
}

/// Let the watcher run until it waits for its next tick.
async fn settled(waiter: &ManualWaiter, waits: u64) {
    while waiter.waits() < waits {
        tokio::task::yield_now().await;
    }
}

/// `ticks` ticks of the watcher (100 ms each), waiting for it after each one.
async fn advance(waiter: &ManualWaiter, ticks: u64) {
    for _ in 0..ticks {
        let next = waiter.waits().saturating_add(1);
        waiter.tick();
        settled(waiter, next).await;
    }
}

#[tokio::test]
async fn a_version_bump_is_seen_after_one_tick_with_no_flag_pass() {
    let store = Arc::new(MemoryStore::new());
    store.put_meta(&key_of("sa"), announced(1));
    let shared: Arc<dyn Store> = store.clone();
    let setup = setup(&[("a", shared)], ConnStates::default());
    let (registry, handles) = registry(&setup, &[ONE]);
    assert_eq!(
        handles.first().unwrap().0.refresh().await,
        0,
        "the first load"
    );
    let waiter = Arc::new(ManualWaiter::new());
    let (stop, stopped) = watch::channel(false);
    let task = {
        let (registry, waiter) = (Arc::clone(&registry), Arc::clone(&waiter));
        tokio::spawn(async move {
            run_meta_watch("a", registry, waiter.as_ref(), stopped).await;
        })
    };
    settled(&waiter, 1).await;
    advance(&waiter, 1).await; // the first tick arms the binding
    advance(&waiter, 49).await;
    assert_eq!(store.meta_calls(), 0, "nothing is read before 5 s");
    advance(&waiter, 1).await;
    let seen = handles.first().unwrap().0.meta_of("sa").unwrap();
    assert_eq!(seen.meta.version, Some(1));
    store.put_meta(&key_of("sa"), announced(2));
    advance(&waiter, 50).await;
    let seen = handles.first().unwrap().0.meta_of("sa").unwrap();
    assert_eq!(seen.meta.version, Some(2), "seen after one interval");
    assert_eq!(store.meta_calls(), 2, "one call for each due time");
    // the shutdown ends the task
    let _ = stop.send(true);
    task.await.unwrap();
}

#[tokio::test]
async fn two_flag_sets_on_one_connection_share_the_state_of_the_connection() {
    let log = capture_logs();
    let store = Arc::new(MemoryStore::new());
    store.put_meta(&key_of("sa"), MetaRead::Denied);
    let shared: Arc<dyn Store> = store.clone();
    let states = ConnStates::default();
    let setup = setup(&[("a", shared)], states.clone());
    let (registry, handles) = registry(&setup, &[ONE, ONE]);
    for handle in &handles {
        assert_eq!(handle.0.refresh().await, 0, "the first load");
    }
    let waiter = Arc::new(ManualWaiter::new());
    let (stop, stopped) = watch::channel(false);
    let task = {
        let (registry, waiter) = (Arc::clone(&registry), Arc::clone(&waiter));
        tokio::spawn(async move {
            run_meta_watch("a", registry, waiter.as_ref(), stopped).await;
        })
    };
    settled(&waiter, 1).await;
    advance(&waiter, 151).await;
    assert_eq!(
        store.meta_calls(),
        1,
        "the first read is denied for both flag sets, then off until the retry is due"
    );
    assert_eq!(log.lines_with("may not read the metadata"), 1);
    assert!(states.of("a").is_off());
    // a state made new (the connection settings changed) starts again
    assert!(!ConnStates::default().of("a").is_off());
    let _ = stop.send(true);
    task.await.unwrap();
}

#[tokio::test]
async fn a_store_that_hangs_delays_no_other_connection_and_no_flag_pass() {
    let fine = Arc::new(MemoryStore::new());
    fine.put_meta(&key_of("sb"), announced(7));
    let (hung, fine_dyn): (Arc<dyn Store>, Arc<dyn Store>) = (Arc::new(Hangs), fine.clone());
    let setup = setup(&[("a", hung), ("b", fine_dyn)], ConnStates::default());
    let (registry, handles) = registry(&setup, &[ONE, ONE_B]);
    for handle in &handles {
        assert_eq!(handle.0.refresh().await, 0, "the first load");
    }
    let (wait_a, wait_b) = (Arc::new(ManualWaiter::new()), Arc::new(ManualWaiter::new()));
    let (stop, stopped) = watch::channel(false);
    let mut tasks = Vec::new();
    for (name, waiter) in [("a", &wait_a), ("b", &wait_b)] {
        let (registry, waiter, stopped) =
            (Arc::clone(&registry), Arc::clone(waiter), stopped.clone());
        tasks.push(tokio::spawn(async move {
            run_meta_watch(name, registry, waiter.as_ref(), stopped).await;
        }));
    }
    settled(&wait_a, 1).await;
    settled(&wait_b, 1).await;
    advance(&wait_a, 50).await;
    wait_a.tick(); // `a` now hangs inside its first read
    advance(&wait_b, 51).await;
    let seen = handles.get(1).unwrap().0.meta_of("sb").unwrap();
    assert_eq!(seen.meta.version, Some(7), "`b` ticks on while `a` hangs");
    // a flag pass of the set that follows the hanging connection is not held by the watcher
    assert_eq!(handles.first().unwrap().0.refresh().await, 0);
    let _ = stop.send(true);
    for task in tasks {
        // the hung task is stopped by the signal as well
        let _ = tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn a_metadata_failure_is_told_once_for_each_distinct_text() {
    let log = capture_logs();
    let store = Arc::new(MemoryStore::new());
    store.put_meta(&key_of("sa"), announced(1));
    let shared: Arc<dyn Store> = store.clone();
    let setup = setup(&[("a", shared)], ConnStates::default());
    let (registry, handles) = registry(&setup, &[ONE]);
    assert_eq!(
        handles.first().unwrap().0.refresh().await,
        0,
        "the first load"
    );
    let waiter = Arc::new(ManualWaiter::new());
    let (stop, stopped) = watch::channel(false);
    let task = {
        let (registry, waiter) = (Arc::clone(&registry), Arc::clone(&waiter));
        tokio::spawn(async move {
            run_meta_watch("a", registry, waiter.as_ref(), stopped).await;
        })
    };
    settled(&waiter, 1).await;
    store.put_meta(&key_of("sa"), MetaRead::Failed);
    advance(&waiter, 101).await;
    assert_eq!(
        log.lines_with("metadata of the segment writer could not be read"),
        1
    );
    store.put_meta(&key_of("sa"), announced(2));
    advance(&waiter, 50).await;
    store.put_meta(&key_of("sa"), MetaRead::Failed);
    advance(&waiter, 50).await;
    assert_eq!(
        log.lines_with("metadata of the segment writer could not be read"),
        2,
        "told again after a read that worked"
    );
    let _ = stop.send(true);
    task.await.unwrap();
}
