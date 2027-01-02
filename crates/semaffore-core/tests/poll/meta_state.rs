//! The state of the metadata read: one for each connection (semaphore keeps it per provider: `disableMeta`,
//! `metaOff`, `metaCheck`), a failed read never ends a denial, a failed read keeps the last good fields and the
//! malformed mark (`keepMeta`), and a read in flight leaves the last good fields readable.

use rstest::rstest;
use semaffore_testhelpers::announced;
use semaffore_testhelpers::segment_stats;
use semaffore_testhelpers::watch_pass;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use semaffore_core::{
    ConnStates, Due, MetaFault, MetaRead, SegmentSetup, Segments, Store, Ticker, Trace,
};
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentStatus;
use semaffore_testhelpers::{
    ManualTicker, MemoryStore, ScriptedStore, StoreCall, capture_logs, within_test_timeout,
};

const TWO: &str = "segments:
  - {name: sa, connection: a, mode: snapshot}
  - {name: sb, connection: b, mode: snapshot}
";
const ONE: &str = "segments:\n  - {name: sa, connection: a, mode: snapshot}\n";

fn shared<S: Store + 'static>(store: &Arc<S>) -> Arc<dyn Store> {
    Arc::<S>::clone(store)
}

fn key_of(name: &str) -> String {
    semaffore_core::meta_key("", name)
}

#[cfg(test)]
fn rig(yaml: &str, stores: &[(&str, Arc<dyn Store>)]) -> (Segments, Arc<ManualTicker>) {
    let clock = Arc::new(ManualTicker::default());
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores: stores
            .iter()
            .map(|(name, store)| ((*name).to_owned(), Arc::clone(store)))
            .collect::<BTreeMap<_, _>>(),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let doc = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
        .unwrap();
    (setup.build(&doc.segments), clock)
}

fn store_with(name: &str, read: MetaRead) -> Arc<MemoryStore> {
    let store = Arc::new(MemoryStore::new());
    fill(&store, name, read);
    store
}

fn fill(store: &MemoryStore, name: &str, read: MetaRead) {
    store.put_set(
        &semaffore_core::default_key("", name, semaffore_config::Layout::Set),
        &["alice"],
    );
    store.put_meta(&key_of(name), read);
}

#[rstest]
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
    let loads = segment_stats(&segments).snapshot_loads;
    b.put_meta(&key_of("sb"), announced(2));
    pass(&segments).await;
    assert_eq!(
        segment_stats(&segments).snapshot_loads,
        loads.saturating_add(2)
    );
    assert_eq!(segments.meta_of("sb").unwrap().meta.version, Some(2));
}

/// A refused read lifts the mark of an unsupported format only where the same call read a supported one (semaphore
/// `disableMeta`). `sa` is refused; `sb` is answered as the row says.
#[rstest]
#[case::refused_too(unsupported(), MetaRead::Denied, true, 0)]
#[case::failed(unsupported(), MetaRead::Failed, true, 0)]
#[case::read_as_supported(unsupported(), announced(2), false, 1)]
#[case::no_hash(unsupported(), MetaRead::Absent, false, 1)]
#[case::newly_unsupported(announced(1), unsupported(), true, 0)]
#[tokio::test]
async fn a_denied_read_keeps_the_unsupported_formats(
    #[case] first: MetaRead,
    #[case] second: MetaRead,
    #[case] kept: bool,
    #[case] supported_again: usize,
) {
    let log = capture_logs();
    let a = store_with("sa", unsupported());
    fill(&a, "sb", first);
    let yaml = "segments:
  - {name: sa, connection: a, mode: snapshot}
  - {name: sb, connection: a, mode: snapshot}
";
    let (segments, _) = rig(yaml, &[("a", shared(&a))]);
    segments.follow_meta().await;
    a.put_meta(&key_of("sa"), MetaRead::Denied);
    a.put_meta(&key_of("sb"), second);
    segments.follow_meta().await;
    let marked: Vec<(String, bool)> = segments
        .info()
        .snapshots
        .into_iter()
        .map(|state| (state.name, state.unsupported.is_some()))
        .collect();
    assert_eq!(marked, [("sa".to_owned(), true), ("sb".to_owned(), kept)]);
    assert_eq!(
        (
            log.lines_with("a segment uses an unsupported metadata format"),
            log.lines_with("a segment metadata format is supported again"),
        ),
        (2, supported_again)
    );
}

fn unsupported() -> MetaRead {
    MetaRead::Unsupported(Some(2), false)
}

#[rstest]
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

#[rstest]
#[tokio::test]
async fn a_malformed_hash_is_told_once_across_a_failed_read() {
    let log = capture_logs();
    let a = store_with("sa", MetaRead::Bad(MetaFault::NotAHash));
    let (segments, _) = rig(ONE, &[("a", shared(&a))]);
    pass(&segments).await;
    assert_eq!(log.lines_with("malformed"), 1);
    a.put_meta(&key_of("sa"), MetaRead::Failed);
    pass(&segments).await;
    a.put_meta(&key_of("sa"), MetaRead::Bad(MetaFault::NotAHash));
    pass(&segments).await;
    assert_eq!(
        log.lines_with("malformed"),
        1,
        "the failed read kept the mark"
    );
}

#[rstest]
#[tokio::test]
async fn the_last_good_read_stays_readable_while_a_read_is_in_flight() {
    let slow = Arc::new(ScriptedStore::new());
    fill(slow.data(), "sa", announced(1));
    let (segments, _) = rig(ONE, &[("a", shared(&slow))]);
    let segments = Arc::new(segments);
    pass(&segments).await;
    let hold = slow.hold(StoreCall::Metadata);
    let reading = {
        let segments = Arc::clone(&segments);
        tokio::spawn(async move { pass(&segments).await })
    };
    assert!(hold.arrived(1).await);
    assert_eq!(segments.meta_of("sa").unwrap().meta.version, Some(1));
    hold.release(1);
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

async fn stale_of(segments: &Segments) -> bool {
    let alice = serde_json::Value::String("alice".to_owned());
    segments
        .prefetch_traced(&[("sa", "alice")], &Trace::off())
        .await
        .answer("sa", Some(&alice))
        .status
        == SegmentStatus::Stale
}

#[rstest]
#[tokio::test]
async fn a_slow_read_that_worked_is_fresh_from_the_time_it_ended() {
    let slow = Arc::new(ScriptedStore::new());
    let inner = slow.data();
    inner.put_set(
        &semaffore_core::default_key("", "sa", semaffore_config::Layout::Set),
        &["alice"],
    );
    inner.put_version("ver", "1");
    let clock = Arc::new(ManualTicker::default());
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared(&slow))]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let doc = semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file("segments:\n  - {name: sa, connection: a, mode: snapshot, version: {key: ver, interval: 1s}}\n"))
    .unwrap();
    let segments = setup.build(&doc.segments);
    assert_eq!(segments.refresh().await, 0);
    let start = clock.elapsed();
    let _ = segments.watch_due("a", start, &mut |_| Duration::ZERO);
    segments.watch_overdue("a");
    // the version moved: the watcher pulls the set, and the read takes four intervals
    inner.put_version("ver", "2");
    // the set read is held while the clock of the test goes on
    let hold = slow.hold(StoreCall::Members);
    let read = within_test_timeout("the pass", watch_pass(&segments, "a", Due::ALL, None));
    let (unread, ()) = tokio::join!(read, async {
        assert!(hold.arrived(1).await);
        clock.advance(Duration::from_secs(4));
        hold.release(1);
    });
    assert_eq!(unread.unwrap(), 0);
    assert_eq!(
        clock.elapsed(),
        start.checked_add(Duration::from_secs(4)).unwrap()
    );
    // one second after the read ended is fresh; counted from its start it would be five intervals old
    clock.advance(Duration::from_secs(1));
    segments.watch_overdue("a");
    assert!(!stale_of(&segments).await);
}

#[rstest]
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

#[rstest]
#[tokio::test]
async fn a_sibling_flag_set_reads_in_full_while_the_connection_denies_the_metadata() {
    let store = store_with("sa", announced(1));
    let clock = Arc::new(ManualTicker::default());
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared(&store))]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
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
    let loads = segment_stats(&second).snapshot_loads;
    assert_eq!(pass(&second).await, 0);
    assert_eq!(
        segment_stats(&second).snapshot_loads,
        loads.saturating_add(1),
        "read in full"
    );
}
