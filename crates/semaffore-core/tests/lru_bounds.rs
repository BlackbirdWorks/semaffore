//! `lru.shards` and `lru.maxEntries` come from a document: a huge value must not make the relay allocate by it.
//! semaphore has no bound and allocates `min(shards, maxEntries)` locks at once, so it dies the same way.

use std::collections::BTreeMap;
use std::sync::Arc;

use rstest::rstest;
use semaffore_config::LruSettings;
use semaffore_core::{CallBound, ConnStates, SegmentSetup, Store, TimerWaiter, Trace};
use semaffore_rules::SegmentLookup;
use semaffore_rules::SegmentState::Member;
use semaffore_testhelpers::{ManualTicker, SwitchStore};

const HUGE: i64 = 1_000_000_000_000_000;

#[rstest]
#[case::shards_in_the_document(Some((10_000, HUGE)), None)]
#[case::max_entries_in_the_document(Some((HUGE, 16)), None)]
#[case::both_in_the_document(Some((HUGE, HUGE)), None)]
#[case::shards_in_the_bootstrap_key(None, Some((10_000, HUGE)))]
#[case::max_entries_in_the_bootstrap_key(None, Some((HUGE, 16)))]
#[case::both_in_the_bootstrap_key(None, Some((HUGE, HUGE)))]
#[tokio::test]
async fn a_huge_cache_setting_is_not_allocated_up_front(
    #[case] document: Option<(i64, i64)>,
    #[case] bootstrap: Option<(i64, i64)>,
) {
    let lru = document.map_or_else(String::new, |(entries, shards)| {
        format!(", lru: {{maxEntries: {entries}, shards: {shards}}}")
    });
    let yaml = format!(
        "segments:\n  - {{name: big, connection: c, mode: lookup{lru}}}\n  - {{name: other, connection: c, mode: lookup}}\n"
    );
    let definitions =
        semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(&yaml))
            .map_or_else(|_| Vec::new(), |document| document.segments);
    let store: Arc<dyn Store> = Arc::new(SwitchStore {
        member: |_| true,
        ..SwitchStore::answering()
    });
    let setup = SegmentSetup {
        stores: BTreeMap::from([("c".to_owned(), store)]),
        prefixes: BTreeMap::new(),
        clock: Arc::new(ManualTicker::default()),
        lru: bootstrap.map(|(entries, shards)| {
            let settings = serde_json::json!({"maxEntries": entries, "shards": shards});
            serde_json::from_value::<LruSettings>(settings).unwrap()
        }),
        max_id: 0,
        normalize: semaffore_core::Normalize::None,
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
        [Member, Member]
    );
}
