//! The status a snapshot segment answers with when it holds no set (semaphore `TestHolderAnswer`, the rows "missing
//! under unknown, then the store fails", "missing under notMember, then the store fails", "missing under unknown is an
//! answer" and "missing is an answer"): `failed` is a store error, `stale` an old set that is still served.

#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::Arc;

use semaffore_config::SegmentsDocument;
use semaffore_core::segments::{ConnStates, Due, SegmentSetup, Segments, Store};
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::{ManualTicker, MemoryStore};

fn shared(store: &Arc<MemoryStore>) -> Arc<dyn Store> {
    store.clone()
}

fn rig(missing: &str, store: &Arc<MemoryStore>) -> Segments {
    let setup = SegmentSetup {
        states: ConnStates::default(),
        stores: BTreeMap::from([("a".to_owned(), shared(store))]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: None,
        max_id: 0,
    };
    let yaml = format!(
        "segments:\n  - {{name: sa, connection: a, mode: snapshot, missingKey: {missing}, onError: unknown, version: {{key: ver, interval: 1s}}}}\n"
    );
    setup.build(&SegmentsDocument::from_yaml(&yaml).unwrap().segments)
}

#[tokio::test]
async fn a_snapshot_with_no_set_answers_by_what_the_store_last_said() {
    struct Row {
        name: &'static str,
        missing: &'static str,
        fails_after: bool,
        want: (SegmentState, bool, bool),
    }
    let rows = [
        // the store said "missing" and the policy is unknown: an answer, not a failure (onError is not applied)
        Row {
            name: "missing under unknown is an answer",
            missing: "unknown",
            fails_after: false,
            want: (SegmentState::Unknown, false, false),
        },
        Row {
            name: "missing is an answer",
            missing: "notMember",
            fails_after: false,
            want: (SegmentState::NotMember, false, false),
        },
        // no set to serve as stale data: a store error
        Row {
            name: "missing under unknown, then the store fails",
            missing: "unknown",
            fails_after: true,
            want: (SegmentState::Unknown, true, false),
        },
        Row {
            name: "missing under notMember, then the store fails",
            missing: "notMember",
            fails_after: true,
            want: (SegmentState::NotMember, false, true),
        },
    ];
    for row in rows {
        let store = Arc::new(MemoryStore::new());
        store.put_version("ver", "1");
        let segments = rig(row.missing, &store);
        assert_eq!(segments.refresh().await, 0, "{}", row.name);
        if row.fails_after {
            store.set_down(true);
            let _ = segments.watch_due("a", std::time::Duration::ZERO, &mut |_| {
                std::time::Duration::ZERO
            });
            assert_eq!(segments.watch_pass("a", Due::ALL).await, 1, "{}", row.name);
        }
        let got = segments.prefetch(&[("sa", "alice")]).await;
        let subject = serde_json::Value::String("alice".to_owned());
        let have = (
            got.state("sa", Some(&subject)),
            got.failed("sa", Some(&subject)),
            got.stale("sa", Some(&subject)),
        );
        assert_eq!(have, row.want, "{}", row.name);
    }
}
