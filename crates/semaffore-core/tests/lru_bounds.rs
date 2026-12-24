//! `lru.shards` and `lru.maxEntries` come from a document: a huge value must not make the relay allocate by it.
//! semaphore has no bound and allocates `min(shards, maxEntries)` locks at once, so it dies the same way.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use semaffore_config::LruSettings;
use semaffore_core::poll::TimerWaiter;
use semaffore_core::segments::{
    CallBound, Command, ConnStates, Reply, SegmentSetup, Store, StoreError,
};
use semaffore_core::source::BoxFuture;
use semaffore_core::trace::Trace;
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::Member;
use semaffore_testhelpers::ManualTicker;

/// Every id is in every set.
struct All;

impl Store for All {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        Box::pin(async move {
            Ok(commands
                .iter()
                .map(|command| {
                    Ok(match command {
                        Command::Members { ids, .. } => Reply::Flags(vec![true; ids.len()]),
                        Command::Exists { .. } => Reply::Exists(true),
                    })
                })
                .collect())
        })
    }

    fn members<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, Result<Option<HashSet<String>>, StoreError>> {
        Box::pin(async { Ok(None) })
    }

    fn version<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async { Ok(None) })
    }
}

const HUGE: i64 = 1_000_000_000_000_000;

#[tokio::test]
async fn a_huge_cache_setting_is_not_allocated_up_front() {
    struct Case {
        name: &'static str,
        document: Option<(i64, i64)>,
        bootstrap: Option<(i64, i64)>,
    }
    let cases = [
        Case {
            name: "shards in the document",
            document: Some((10_000, HUGE)),
            bootstrap: None,
        },
        Case {
            name: "maxEntries in the document",
            document: Some((HUGE, 16)),
            bootstrap: None,
        },
        Case {
            name: "both in the document",
            document: Some((HUGE, HUGE)),
            bootstrap: None,
        },
        Case {
            name: "shards in the bootstrap key",
            document: None,
            bootstrap: Some((10_000, HUGE)),
        },
        Case {
            name: "maxEntries in the bootstrap key",
            document: None,
            bootstrap: Some((HUGE, 16)),
        },
        Case {
            name: "both in the bootstrap key",
            document: None,
            bootstrap: Some((HUGE, HUGE)),
        },
    ];
    for case in cases {
        let lru = case.document.map_or_else(String::new, |(entries, shards)| {
            format!(", lru: {{maxEntries: {entries}, shards: {shards}}}")
        });
        let yaml = format!(
            "segments:\n  - {{name: big, connection: c, mode: lookup{lru}}}\n  - {{name: other, connection: c, mode: lookup}}\n"
        );
        let definitions =
            semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(&yaml))
                .map_or_else(|_| Vec::new(), |document| document.segments);
        let store: Arc<dyn Store> = Arc::new(All);
        let setup = SegmentSetup {
            stores: BTreeMap::from([("c".to_owned(), store)]),
            prefixes: BTreeMap::new(),
            clock: Arc::new(ManualTicker::default()),
            lru: case.bootstrap.map(|(entries, shards)| {
                let settings = serde_json::json!({"maxEntries": entries, "shards": shards});
                serde_json::from_value::<LruSettings>(settings).unwrap()
            }),
            max_id: 0,
            normalize: semaffore_core::segments::Normalize::None,
            states: ConnStates::default(),
            call: CallBound::new(None, Arc::new(TimerWaiter)),
        };
        let segments = setup.build(&definitions);
        let got = segments
            .prefetch_traced(&[("big", "u"), ("other", "u")], &Trace::off())
            .await;
        let id = serde_json::json!("u");
        assert_eq!(
            [got.state("big", Some(&id)), got.state("other", Some(&id))],
            [Member, Member],
            "{}",
            case.name
        );
    }
}
