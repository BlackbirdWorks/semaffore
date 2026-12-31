//! The overdue rule reads one clock: a snapshot set that no refresh reaches for more than three intervals is stale,
//! however long the relay has run before the watcher started (semaphore `checkOverdue`).

use rstest::rstest;
use semaffore_core::{Due, SegmentSetup, Segments, Store, Trace};
use semaffore_rules::{SegmentLookup as _, SegmentStatus};
use semaffore_testhelpers::{ManualTicker, MemoryStore, watch_pass};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const DOCUMENT: &str =
    "segments:\n  - {name: sa, connection: a, mode: snapshot, version: {key: ver, interval: 1s}}\n";

/// The status of an answer, and how many sets `info` counts healthy and failing.
async fn told(segments: &Segments) -> (SegmentStatus, usize, usize) {
    let alice = serde_json::Value::String("alice".to_owned());
    let status = segments
        .prefetch_traced(&[("sa", "alice")], &Trace::off())
        .await
        .answer("sa", Some(&alice))
        .status;
    let info = segments.info();
    (status, info.healthy, info.store_error)
}

/// A set refreshed once, after the relay has run for `uptime`.
async fn refreshed_after(uptime: Duration) -> (Segments, Arc<ManualTicker>) {
    let store = Arc::new(MemoryStore::new());
    let key = semaffore_core::default_key("", "sa", semaffore_config::Layout::Set);
    store.put_set(&key, &["alice"]);
    store.put_version("ver", "1");
    let shared: Arc<dyn Store> = store;
    let clock = Arc::new(ManualTicker::default());
    let setup = SegmentSetup {
        states: semaffore_core::ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let doc =
        semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(DOCUMENT))
            .unwrap();
    let segments = setup.build(&doc.segments);
    clock.advance(uptime);
    let _ = segments.watch_due("a", Duration::ZERO, &mut |_| Duration::ZERO);
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(watch_pass(&segments, "a", Due::ALL, None).await, 0);
    (segments, clock)
}

#[rstest]
#[case::at_the_start(Duration::ZERO)]
#[case::after_an_hour(Duration::from_hours(1))]
#[case::after_thirty_days(Duration::from_hours(720))]
#[tokio::test]
async fn watch_overdue(#[case] uptime: Duration) {
    let (segments, clock) = refreshed_after(uptime).await;
    clock.advance(Duration::from_secs(3));
    segments.watch_overdue("a");
    assert_eq!(told(&segments).await, (SegmentStatus::Healthy, 1, 0));
    clock.advance(Duration::from_millis(1));
    segments.watch_overdue("a");
    assert_eq!(told(&segments).await, (SegmentStatus::Stale, 0, 1));
}
