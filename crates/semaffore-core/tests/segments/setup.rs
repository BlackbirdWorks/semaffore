//! `SegmentSetup::build`, `Segments::checked_by_object` and `SystemTicker::start`.

use std::collections::BTreeMap;
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{FileId, SegmentSetup, Segments, Store, SystemTicker, Ticker, Trace};
use semaffore_testhelpers::MemoryStore;

fn setup(store: &Arc<MemoryStore>) -> SegmentSetup {
    let store = Arc::<MemoryStore>::clone(store);
    SegmentSetup {
        stores: BTreeMap::from([("v".to_owned(), store as Arc<dyn Store>)]),
        ..semaffore_testhelpers::segment_setup()
    }
}

fn definitions(entries: &str) -> semaffore_config::SegmentsDocument {
    let body = semaffore_testhelpers::segments_file(&format!("segments:\n{entries}"));
    semaffore_testhelpers::segments_document(&body).unwrap()
}

// `want`: static, dynamic, rejected.
#[rstest]
#[case::members_in_the_file("  - {name: s, members: [u]}\n", (1, 0, 0))]
#[case::a_lookup("  - {name: n, connection: v, mode: lookup}\n", (0, 1, 0))]
#[case::a_snapshot_by_default("  - {name: n, connection: v}\n", (0, 1, 0))]
#[case::a_connection_that_is_not_there("  - {name: n, connection: w}\n", (0, 1, 1))]
fn build(#[case] entries: &str, #[case] want: (usize, usize, usize)) {
    let store = Arc::new(MemoryStore::new());
    let counts = setup(&store).build(&definitions(entries).segments).counts();
    assert_eq!(counts, want);
}

// Two flag sets that list one file share the cache of its lookup segment; another file has its own. `want`: the calls to
// the store for the two lookups.
#[rstest]
#[case::the_same_file("segments.yaml", 1)]
#[case::another_file("other.yaml", 2)]
#[tokio::test]
async fn checked_by_object(#[case] second: &str, #[case] want: u64) {
    let store = Arc::new(MemoryStore::new());
    let setup = setup(&store);
    let made = |key: &str| -> Segments {
        let document =
            definitions("  - {name: n, connection: v, mode: lookup, lru: {hold: false}}\n");
        let id = FileId::new("v", key, b"n");
        setup
            .build(&document.segments)
            .checked_by_object(&setup, &[(id, Arc::new(document.clone()))])
    };
    let (first, second) = (made("segments.yaml"), made(second));
    for segments in [&first, &second] {
        segments
            .prefetch_traced(&[("n", "alice")], &Trace::off())
            .await;
    }
    assert_eq!(store.calls(), want);
}

// The clock starts at its making and does not go back.
#[rstest]
fn start() {
    let clock = SystemTicker::start();
    let first = clock.elapsed();
    assert!(clock.elapsed() >= first);
}
