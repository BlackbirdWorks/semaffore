//! The status a snapshot segment answers with (semaphore `TestHolderAnswer`, all ten rows): `failed` is a store
//! error, `stale` an old set that is still served.

use rstest::rstest;
use semaffore_testhelpers::watch_pass;
use std::collections::BTreeMap;
use std::sync::Arc;

use semaffore_core::{ConnStates, Due, SegmentSetup, Segments, Store, Trace, default_key};
use semaffore_rules::SegmentStatus;
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::{ManualTicker, MemoryStore};

fn shared(store: &Arc<MemoryStore>) -> Arc<dyn Store> {
    Arc::<MemoryStore>::clone(store)
}

fn rig(missing: &str, store: &Arc<MemoryStore>) -> (Segments, Arc<ManualTicker>) {
    let clock = Arc::new(ManualTicker::default());
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared(store))]),
        prefixes: BTreeMap::new(),
        clock: Arc::<ManualTicker>::clone(&clock),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
    };
    let yaml = format!(
        "segments:\n  - {{name: sa, connection: a, mode: snapshot, missingKey: {missing}, onError: unknown, version: {{key: ver, interval: 1s}}}}\n"
    );
    let segments = setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(&yaml))
            .unwrap()
            .segments,
    );
    (segments, clock)
}

/// How the store and the set got to the state a row asks about.
#[derive(Clone, Copy)]
enum Setup {
    /// No refresh ran.
    NeverLoaded,
    /// The store is down at the first refresh.
    FirstLoadFailed,
    /// The set was read.
    Loaded,
    /// The set was read, then the version read failed.
    StaleAfterAnError,
    /// The set was read, then no refresh worked for more than three intervals.
    Overdue,
    /// The store said the key is missing.
    Missing,
    /// The store said the key is missing, then it failed.
    MissingThenFails,
}

/// The first refresh: what the store holds then, and whether it answers.
async fn first_refresh(setup: Setup, store: &MemoryStore, segments: &Segments) {
    match setup {
        Setup::NeverLoaded => {}
        Setup::FirstLoadFailed => {
            store.set_down(true);
            assert_eq!(segments.refresh().await, 1);
        }
        Setup::Loaded | Setup::StaleAfterAnError | Setup::Overdue => {
            store.put_set(
                &default_key("", "sa", semaffore_config::Layout::Set),
                &["alice"],
            );
            store.put_version("ver", "1");
            assert_eq!(segments.refresh().await, 0);
        }
        Setup::Missing | Setup::MissingThenFails => {
            store.put_version("ver", "1");
            assert_eq!(segments.refresh().await, 0);
        }
    }
}

/// What happens to the set after the first refresh.
async fn then(setup: Setup, store: &MemoryStore, segments: &Segments, clock: &ManualTicker) {
    match setup {
        Setup::StaleAfterAnError | Setup::MissingThenFails => {
            store.set_down(true);
            let _ = segments.watch_due("a", std::time::Duration::ZERO, &mut |_| {
                std::time::Duration::ZERO
            });
            assert_eq!(watch_pass(segments, "a", Due::ALL, None).await, 1,);
        }
        Setup::Overdue => {
            let _ = segments.watch_due("a", std::time::Duration::ZERO, &mut |_| {
                std::time::Duration::ZERO
            });
            segments.watch_overdue("a");
            clock.advance(std::time::Duration::from_secs(4));
            segments.watch_overdue("a");
        }
        Setup::NeverLoaded | Setup::FirstLoadFailed | Setup::Loaded | Setup::Missing => {}
    }
}

#[rstest]
#[case::never_loaded("notMember", Setup::NeverLoaded, "alice", (SegmentState::Unknown, true, false))]
#[case::first_load_failed("notMember", Setup::FirstLoadFailed, "alice", (SegmentState::Unknown, true, false))]
#[case::member("notMember", Setup::Loaded, "alice", (SegmentState::Member, false, false))]
#[case::not_a_member("notMember", Setup::Loaded, "bob", (SegmentState::NotMember, false, false))]
#[case::stale_after_an_error("notMember", Setup::StaleAfterAnError, "alice", (SegmentState::Member, false, true))]
#[case::overdue("notMember", Setup::Overdue, "alice", (SegmentState::Member, false, true))]
// the store said "missing" and the policy is unknown: an answer, not a failure (onError is not applied)
#[case::missing_under_unknown_is_an_answer("unknown", Setup::Missing, "alice", (SegmentState::Unknown, false, false))]
#[case::missing_is_an_answer("notMember", Setup::Missing, "alice", (SegmentState::NotMember, false, false))]
// no set to serve as stale data: a store error
#[case::missing_under_unknown_then_the_store_fails("unknown", Setup::MissingThenFails, "alice", (SegmentState::Unknown, true, false))]
#[case::missing_under_not_member_then_the_store_fails("notMember", Setup::MissingThenFails, "alice", (SegmentState::NotMember, false, true))]
#[tokio::test]
async fn a_snapshot_answers_by_what_the_store_last_said(
    #[case] missing: &str,
    #[case] setup: Setup,
    #[case] id: &str,
    #[case] want: (SegmentState, bool, bool),
) {
    let store = Arc::new(MemoryStore::new());
    let (segments, clock) = rig(missing, &store);
    first_refresh(setup, &store, &segments).await;
    then(setup, &store, &segments, &clock).await;
    let got = segments.prefetch_traced(&[("sa", id)], &Trace::off()).await;
    let subject = serde_json::Value::String(id.to_owned());
    let have = (
        got.state("sa", Some(&subject)),
        got.answer("sa", Some(&subject)).status == SegmentStatus::StoreError,
        got.answer("sa", Some(&subject)).status == SegmentStatus::Stale,
    );
    assert_eq!(have, want);
}
