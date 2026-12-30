//! A pull of a snapshot set takes the place of the held one only when the members differ.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;

use futures_util::FutureExt as _;
use rstest::rstest;
use semaffore_core::{ConnStates, Due, SegmentSetup, Segments, Store, Trace, default_key};
use semaffore_rules::SegmentLookup as _;
use semaffore_rules::SegmentState::{self, Member, NotMember};
use semaffore_testhelpers::{ManualTicker, MemoryStore, watch_pass};

async fn states_of(segments: &Segments) -> [SegmentState; 2] {
    let mut got = [NotMember; 2];
    for (state, id) in got.iter_mut().zip(["alice", "bob"]) {
        let held = segments.prefetch_traced(&[("s", id)], &Trace::off()).await;
        *state = held.state("s", Some(&serde_json::Value::from(id)));
    }
    got
}

/// What the writer leaves in the store before the next pull; `installed` whether the pull puts a new set in place.
#[rstest]
#[case::the_same_members(&["alice"], false, [Member, NotMember])]
#[case::the_same_members_written_twice(&["alice", "alice"], false, [Member, NotMember])]
#[case::one_member_more(&["alice", "bob"], true, [Member, Member])]
#[case::another_member_in_its_place(&["bob"], true, [NotMember, Member])]
#[case::no_member_left(&[], true, [NotMember, NotMember])]
#[tokio::test]
async fn a_pull_installs_a_set_only_when_it_differs(
    #[case] written: &[&str],
    #[case] installed: bool,
    #[case] want: [SegmentState; 2],
) {
    let store = Arc::new(MemoryStore::new());
    let key = default_key("", "s", semaffore_config::Layout::Set);
    store.put_set(&key, &["alice"]);
    store.put_version("ver", "1");
    let states = ConnStates::default();
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = SegmentSetup {
        states: states.clone(),
        call: semaffore_core::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let body = semaffore_testhelpers::segments_file(
        "segments:\n  - {name: s, connection: a, mode: snapshot, version: {key: ver, interval: 1s}}\n",
    );
    let document = semaffore_testhelpers::segments_document(&body).unwrap();
    let segments = setup.build(&document.segments);
    assert_eq!(segments.refresh().await, 0);
    assert_eq!(states.members_installed().now_or_never(), Some(()));
    let _ = segments.watch_due("a", std::time::Duration::ZERO, &mut |_| {
        std::time::Duration::ZERO
    });
    let reads = store.set_reads();

    store.put_set(&key, written);
    store.put_version("ver", "2");
    assert_eq!(watch_pass(&segments, "a", Due::ALL, None).await, 0);

    assert_eq!(store.set_reads().saturating_sub(reads), 1);
    assert_eq!(
        states.members_installed().now_or_never().is_some(),
        installed
    );
    assert_eq!(states.members_installed().now_or_never(), None);
    assert_eq!(states_of(&segments).await, want);
}

/// An empty set whose key then goes away is read the same, yet installed as missing: it is still one set in memory.
#[tokio::test]
async fn a_set_installed_again_is_counted_once() {
    let store = Arc::new(MemoryStore::new());
    let key = default_key("", "s", semaffore_config::Layout::Set);
    store.put_set(&key, &[]);
    store.put_version("ver", "1");
    let shared: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let body = semaffore_testhelpers::segments_file(
        "segments:\n  - {name: s, connection: a, mode: snapshot, missingKey: notMember, version: {key: ver, interval: 1s}}\n",
    );
    let document = semaffore_testhelpers::segments_document(&body).unwrap();
    let segments = setup.build(&document.segments);
    assert_eq!(segments.refresh().await, 0);
    let _ = segments.watch_due("a", std::time::Duration::ZERO, &mut |_| {
        std::time::Duration::ZERO
    });

    store.remove_set(&key);
    store.put_version("ver", "2");
    assert_eq!(watch_pass(&segments, "a", Due::ALL, None).await, 0);

    assert_eq!(segments.member_generations(), 1);
}
