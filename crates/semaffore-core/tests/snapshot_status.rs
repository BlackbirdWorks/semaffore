//! The status a snapshot segment answers with (semaphore `TestHolderAnswer`, all ten rows): `failed` is a store
//! error, `stale` an old set that is still served.

#![cfg(test)]

use semaffore_testhelpers::watch_pass;
use std::collections::BTreeMap;
use std::sync::Arc;

use semaffore_config::SegmentsDocument;
use semaffore_core::segments::{ConnStates, Due, SegmentSetup, Segments, Store, default_key};
use semaffore_core::trace::Trace;
use semaffore_rules::SegmentStatus;
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::{ManualTicker, MemoryStore};

fn shared(store: &Arc<MemoryStore>) -> Arc<dyn Store> {
    Arc::<MemoryStore>::clone(store)
}

fn rig(missing: &str, store: &Arc<MemoryStore>) -> Segments {
    let setup = SegmentSetup {
        states: ConnStates::default(),
        call: semaffore_core::segments::CallBound::default(),
        stores: BTreeMap::from([("a".to_owned(), shared(store))]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
        normalize: semaffore_core::segments::Normalize::None,
    };
    let yaml = format!(
        "segments:\n  - {{name: sa, connection: a, mode: snapshot, missingKey: {missing}, onError: unknown, version: {{key: ver, interval: 1s}}}}\n"
    );
    setup.build(
        &SegmentsDocument::from_yaml(&semaffore_testhelpers::segments_file(&yaml))
            .unwrap()
            .segments,
    )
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

struct Row {
    name: &'static str,
    missing: &'static str,
    setup: Setup,
    id: &'static str,
    want: (SegmentState, bool, bool),
}

fn rows() -> Vec<Row> {
    let row = |name, missing, setup, id, want| Row {
        name,
        missing,
        setup,
        id,
        want,
    };
    vec![
        row(
            "never loaded",
            "notMember",
            Setup::NeverLoaded,
            "alice",
            (SegmentState::Unknown, true, false),
        ),
        row(
            "first load failed",
            "notMember",
            Setup::FirstLoadFailed,
            "alice",
            (SegmentState::Unknown, true, false),
        ),
        row(
            "member",
            "notMember",
            Setup::Loaded,
            "alice",
            (SegmentState::Member, false, false),
        ),
        row(
            "not a member",
            "notMember",
            Setup::Loaded,
            "bob",
            (SegmentState::NotMember, false, false),
        ),
        row(
            "stale after an error",
            "notMember",
            Setup::StaleAfterAnError,
            "alice",
            (SegmentState::Member, false, true),
        ),
        row(
            "overdue",
            "notMember",
            Setup::Overdue,
            "alice",
            (SegmentState::Member, false, true),
        ),
        // the store said "missing" and the policy is unknown: an answer, not a failure (onError is not applied)
        row(
            "missing under unknown is an answer",
            "unknown",
            Setup::Missing,
            "alice",
            (SegmentState::Unknown, false, false),
        ),
        row(
            "missing is an answer",
            "notMember",
            Setup::Missing,
            "alice",
            (SegmentState::NotMember, false, false),
        ),
        // no set to serve as stale data: a store error
        row(
            "missing under unknown, then the store fails",
            "unknown",
            Setup::MissingThenFails,
            "alice",
            (SegmentState::Unknown, true, false),
        ),
        row(
            "missing under notMember, then the store fails",
            "notMember",
            Setup::MissingThenFails,
            "alice",
            (SegmentState::NotMember, false, true),
        ),
    ]
}

#[tokio::test]
async fn a_snapshot_answers_by_what_the_store_last_said() {
    for row in rows() {
        let store = Arc::new(MemoryStore::new());
        let segments = rig(row.missing, &store);
        match row.setup {
            Setup::NeverLoaded => {}
            Setup::FirstLoadFailed => {
                store.set_down(true);
                assert_eq!(segments.refresh().await, 1, "{}", row.name);
            }
            Setup::Loaded | Setup::StaleAfterAnError | Setup::Overdue => {
                store.put_set(
                    &default_key("", "sa", semaffore_config::Layout::Set),
                    &["alice"],
                );
                store.put_version("ver", "1");
                assert_eq!(segments.refresh().await, 0, "{}", row.name);
            }
            Setup::Missing | Setup::MissingThenFails => {
                store.put_version("ver", "1");
                assert_eq!(segments.refresh().await, 0, "{}", row.name);
            }
        }
        match row.setup {
            Setup::StaleAfterAnError | Setup::MissingThenFails => {
                store.set_down(true);
                let _ = segments.watch_due("a", std::time::Duration::ZERO, &mut |_| {
                    std::time::Duration::ZERO
                });
                assert_eq!(
                    watch_pass(&segments, "a", Due::ALL, None).await,
                    1,
                    "{}",
                    row.name
                );
            }
            Setup::Overdue => {
                let _ = segments.watch_due("a", std::time::Duration::ZERO, &mut |_| {
                    std::time::Duration::ZERO
                });
                segments.watch_overdue("a", std::time::Duration::ZERO);
                segments.watch_overdue("a", std::time::Duration::from_secs(4));
            }
            Setup::NeverLoaded | Setup::FirstLoadFailed | Setup::Loaded | Setup::Missing => {}
        }
        let got = segments
            .prefetch_traced(&[("sa", row.id)], &Trace::off())
            .await;
        let subject = serde_json::Value::String(row.id.to_owned());
        let have = (
            got.state("sa", Some(&subject)),
            got.answer("sa", Some(&subject)).status == SegmentStatus::StoreError,
            got.answer("sa", Some(&subject)).status == SegmentStatus::Stale,
        );
        assert_eq!(have, row.want, "{}", row.name);
    }
}
