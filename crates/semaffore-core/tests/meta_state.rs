//! The state of the metadata read: one for each connection (semaphore keeps it per provider: `disableMeta`,
//! `metaOff`, `metaCheck`), a failed read never ends a denial, a failed read keeps the last good fields and the
//! malformed mark (`keepMeta`), and a read in flight leaves the last good fields readable.

#![cfg(test)]

use semaffore_testhelpers::watch_pass;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use semaffore_core::segments::Ticker;
use semaffore_core::segments::{
    Command, ConnStates, Due, MetaRead, Reply, SdkMeta, SegmentSetup, Segments, Store, StoreError,
};
use semaffore_core::source::BoxFuture;
use semaffore_core::trace::Trace;
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentStatus;
use semaffore_testhelpers::{ManualTicker, MemoryStore, capture_logs};
use tokio::sync::Notify;

const TWO: &str = "segments:
  - {name: sa, connection: a, mode: snapshot}
  - {name: sb, connection: b, mode: snapshot}
";
const ONE: &str = "segments:\n  - {name: sa, connection: a, mode: snapshot}\n";

fn shared<S: Store + 'static>(store: &Arc<S>) -> Arc<dyn Store> {
    Arc::<S>::clone(store)
}

fn key_of(name: &str) -> String {
    semaffore_core::segments::meta_key("", name)
}

fn announced(version: i64) -> MetaRead {
    MetaRead::Found(SdkMeta {
        version: Some(version),
        updated_at: Some("2026-12-20T10:00:00Z".to_owned()),
        members: Some(1),
        pending: false,
        writer: semaffore_core::segments::WriterHints::default(),
    })
}

#[cfg(test)]
fn rig(yaml: &str, stores: &[(&str, Arc<dyn Store>)]) -> (Segments, Arc<ManualTicker>) {
    let clock = Arc::new(ManualTicker::default());
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::segments::CallBound::default(),
        stores: stores
            .iter()
            .map(|(name, store)| ((*name).to_owned(), Arc::clone(store)))
            .collect::<BTreeMap<_, _>>(),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let doc = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
        .unwrap();
    (setup.build(&doc.segments), clock)
}

fn store_with(name: &str, read: MetaRead) -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    store.put_set(
        &semaffore_core::segments::default_key("", name, semaffore_config::Layout::Set),
        &["alice"],
    );
    store.put_meta(&key_of(name), read);
    store
}

#[tokio::test]
async fn a_denied_read_on_one_connection_leaves_the_other_followed() {
    let log = capture_logs();
    let (a, b) = (
        store_with("sa", MetaRead::Denied),
        store_with("sb", announced(1)),
    );
    let (segments, _) = rig(TWO, &[("a", shared(&a)), ("b", shared(&b))]);
    assert_eq!(pass(&segments).await, 0);
    assert_eq!(pass(&segments).await, 0);
    // `a` is off after its first read (one warning, naming the connection); `b` is read at every refresh
    assert_eq!((a.meta_calls(), b.meta_calls()), (1, 2));
    assert_eq!(log.lines_with("may not read the metadata"), 1);
    assert_eq!(log.lines_with("connection=a"), 1);
    assert_eq!(segments.meta_of("sb").unwrap().meta.version, Some(1));
    assert_eq!(segments.meta_of("sa"), None);
    // `b` pulls on a new version (one load of its own), `a` is read in full at every refresh
    let loads = segments.stats().snapshot_loads;
    b.put_meta(&key_of("sb"), announced(2));
    pass(&segments).await;
    assert_eq!(segments.stats().snapshot_loads, loads + 2);
    assert_eq!(segments.meta_of("sb").unwrap().meta.version, Some(2));
}

#[tokio::test]
async fn a_failed_read_never_ends_a_denial_and_the_wait_keeps_doubling() {
    let log = capture_logs();
    let a = store_with("sa", MetaRead::Denied);
    let (segments, clock) = rig(ONE, &[("a", shared(&a))]);
    pass(&segments).await;
    assert_eq!(a.meta_calls(), 1);
    // the first try, after one minute, fails (a timeout, not an answer): still off, the wait is now two minutes
    clock.advance(Duration::from_secs(60));
    a.put_meta(&key_of("sa"), MetaRead::Failed);
    pass(&segments).await;
    assert_eq!(a.meta_calls(), 2);
    clock.advance(Duration::from_secs(60));
    pass(&segments).await;
    assert_eq!(a.meta_calls(), 2, "the wait doubled");
    // the next try is refused again: four minutes now, and no second warning
    clock.advance(Duration::from_secs(60));
    a.put_meta(&key_of("sa"), MetaRead::Denied);
    pass(&segments).await;
    assert_eq!(a.meta_calls(), 3);
    clock.advance(Duration::from_secs(180));
    pass(&segments).await;
    assert_eq!(a.meta_calls(), 3, "the wait doubled again");
    clock.advance(Duration::from_secs(60));
    a.put_meta(&key_of("sa"), announced(1));
    pass(&segments).await;
    assert_eq!(a.meta_calls(), 4);
    assert_eq!(segments.meta_of("sa").unwrap().meta.version, Some(1));
    assert_eq!(
        log.lines_with("may not read the metadata"),
        1,
        "told once for the state"
    );
    assert_eq!(
        log.lines_with("follow"),
        2,
        "one for the denial, one for the end of it"
    );
}

#[tokio::test]
async fn a_malformed_hash_is_told_once_across_a_failed_read() {
    let log = capture_logs();
    let a = store_with("sa", MetaRead::Bad);
    let (segments, _) = rig(ONE, &[("a", shared(&a))]);
    pass(&segments).await;
    assert_eq!(log.lines_with("malformed"), 1);
    a.put_meta(&key_of("sa"), MetaRead::Failed);
    pass(&segments).await;
    a.put_meta(&key_of("sa"), MetaRead::Bad);
    pass(&segments).await;
    assert_eq!(
        log.lines_with("malformed"),
        1,
        "the failed read kept the mark"
    );
}

/// A store whose next metadata read waits to be let go.
struct SlowMeta {
    inner: Arc<MemoryStore>,
    armed: AtomicBool,
    entered: Notify,
    release: Notify,
}

impl Store for SlowMeta {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        self.inner.round_trip(commands)
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        self.inner.members(key)
    }

    fn size<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        self.inner.size(key)
    }

    fn metadata<'a>(
        &'a self,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(async move {
            if self.armed.swap(false, Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.inner.metadata(keys).await
        })
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        self.inner.version(key)
    }
}

#[tokio::test]
async fn the_last_good_read_stays_readable_while_a_read_is_in_flight() {
    let inner = store_with("sa", announced(1));
    let slow = Arc::new(SlowMeta {
        inner,
        armed: AtomicBool::new(false),
        entered: Notify::new(),
        release: Notify::new(),
    });
    let (segments, _) = rig(ONE, &[("a", shared(&slow))]);
    let segments = Arc::new(segments);
    pass(&segments).await;
    slow.armed.store(true, Ordering::SeqCst);
    let reading = {
        let segments = Arc::clone(&segments);
        tokio::spawn(async move { pass(&segments).await })
    };
    slow.entered.notified().await;
    assert_eq!(segments.meta_of("sa").unwrap().meta.version, Some(1));
    slow.release.notify_one();
    reading.await.unwrap();
    assert_eq!(segments.meta_of("sa").unwrap().meta.version, Some(1));
}

/// One watcher tick and one flag pass, as the relay runs them (the metadata is read off the flag pass).
async fn pass(segments: &Segments) -> usize {
    let mut unread = 0_usize;
    for connection in segments.meta_connections() {
        unread = unread.saturating_add(watch_pass(segments, &connection, Due::ALL, None).await);
    }
    unread.saturating_add(segments.refresh().await)
}

/// A store whose set read takes time on the clock of the test.
struct Slow {
    inner: Arc<MemoryStore>,
    clock: Arc<ManualTicker>,
}

impl Store for Slow {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        self.inner.round_trip(commands)
    }

    fn members<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        self.clock.advance(Duration::from_secs(4));
        self.inner.members(key)
    }

    fn version<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        self.inner.version(key)
    }
}

async fn stale_of(segments: &Segments) -> bool {
    let alice = serde_json::Value::String("alice".to_owned());
    segments
        .prefetch_traced(&[("sa", "alice")], &Trace::off())
        .await
        .answer("sa", Some(&alice))
        .status
        == SegmentStatus::Stale
}

#[tokio::test]
async fn a_slow_read_that_worked_is_fresh_from_the_time_it_ended() {
    let inner = Arc::new(MemoryStore::new());
    inner.put_set(
        &semaffore_core::segments::default_key("", "sa", semaffore_config::Layout::Set),
        &["alice"],
    );
    inner.put_version("ver", "1");
    let clock = Arc::new(ManualTicker::default());
    let slow: Arc<dyn Store> = Arc::new(Slow {
        inner: Arc::clone(&inner),
        clock: Arc::clone(&clock),
    });
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::segments::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), slow)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let doc = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file("segments:\n  - {name: sa, connection: a, mode: snapshot, version: {key: ver, interval: 1s}}\n"))
    .unwrap();
    let segments = setup.build(&doc.segments);
    assert_eq!(segments.refresh().await, 0);
    let start = clock.elapsed();
    let _ = segments.watch_due("a", start, &mut |_| Duration::ZERO);
    segments.watch_overdue("a", start);
    // the version moved: the watcher pulls the set, and the read takes four intervals
    inner.put_version("ver", "2");
    assert_eq!(watch_pass(&segments, "a", Due::ALL, None).await, 0);
    assert_eq!(clock.elapsed(), start + Duration::from_secs(4));
    // one second after the read ended is fresh; counted from its start it would be five intervals old
    segments.watch_overdue("a", start + Duration::from_secs(5));
    assert!(!stale_of(&segments).await);
}

#[tokio::test]
async fn a_load_that_works_after_a_failed_watcher_pass_ends_the_failure() {
    let store = store_with("sa", MetaRead::Absent);
    store.put_version("ver", "1");
    let (segments, _) = rig(
        "segments:\n  - {name: sa, connection: a, mode: snapshot, version: {key: ver, interval: 1s}}\n",
        &[("a", shared(&store))],
    );
    let _ = segments.watch_due("a", Duration::ZERO, &mut |_| Duration::ZERO);
    store.set_down(true);
    assert_eq!(watch_pass(&segments, "a", Due::ALL, None).await, 1);
    store.set_down(false);
    // the loader's own retry reads the set: it is no longer failing
    assert_eq!(segments.refresh().await, 0);
    assert!(!stale_of(&segments).await);
}

#[tokio::test]
async fn a_sibling_flag_set_reads_in_full_while_the_connection_denies_the_metadata() {
    let store = store_with("sa", announced(1));
    let clock = Arc::new(ManualTicker::default());
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::segments::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared(&store))]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let doc = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(ONE))
        .unwrap();
    let (first, second) = (setup.build(&doc.segments), setup.build(&doc.segments));
    assert_eq!(pass(&first).await, 0);
    assert_eq!(pass(&second).await, 0);
    assert_eq!(second.meta_of("sa").unwrap().meta.version, Some(1));
    // the writer's user loses HMGET: the first flag set sees the denial, the second does not read the metadata now
    store.put_meta(&key_of("sa"), MetaRead::Denied);
    assert_eq!(pass(&first).await, 0);
    let loads = second.stats().snapshot_loads;
    assert_eq!(pass(&second).await, 0);
    assert_eq!(second.stats().snapshot_loads, loads + 1, "read in full");
}
