//! What the background work reads and what `/info` tells of it: `refresh`, `follow_meta`, `meta_of` and `info`.

use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{LookupSpec, Segments, SnapshotSpec, meta_key};
use semaffore_testhelpers::{ManualTicker, MemoryStore};

use crate::snapshot;

/// The snapshot segment `n`, whose writer announced version 3, over a store that is down or not.
fn segments(down: bool) -> Segments {
    let store = Arc::new(MemoryStore::new());
    store.put_set("set", &["alice"]);
    store.put_meta(&meta_key("", "n"), semaffore_testhelpers::announced(3));
    store.set_down(down);
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", store);
    let spec = SnapshotSpec {
        meta_key: Some(meta_key("", "n")),
        ..snapshot("v")
    };
    segments.add_snapshot("n", spec);
    segments
}

#[rstest]
#[case::the_store_answers(false, 0)]
#[case::the_store_is_down(true, 1)]
#[tokio::test]
async fn refresh(#[case] down: bool, #[case] failed: usize) {
    let segments = segments(down);
    segments.follow_meta().await;
    assert_eq!(segments.refresh().await, failed);
}

// `lookup`: whether the lookup segment `l` follows its metadata too. `want`: the segments that could not be read, which
// counts no snapshot segment, and the version held for `n`.
#[rstest]
#[case::the_store_answers(false, false, (0, Some(3)))]
#[case::the_store_is_down(true, false, (0, None))]
#[case::the_store_answers_with_a_lookup(false, true, (0, Some(3)))]
#[case::the_store_is_down_with_a_lookup(true, true, (1, None))]
#[tokio::test]
async fn follow_meta(#[case] down: bool, #[case] lookup: bool, #[case] want: (usize, Option<i64>)) {
    let mut segments = segments(down);
    if lookup {
        let spec = semaffore_testhelpers::lookup_spec("set".to_owned());
        let meta_key = Some(meta_key("", "l"));
        segments.add_lookup("l", LookupSpec { meta_key, ..spec });
    }
    let unread = segments.follow_meta().await;
    let version = segments.meta_of("n").and_then(|held| held.meta.version);
    assert_eq!((unread, version), want);
}

#[rstest]
#[case::its_name("n", true)]
#[case::a_segment_nobody_defines("z", false)]
#[tokio::test]
async fn meta_of(#[case] name: &str, #[case] held: bool) {
    let segments = segments(false);
    segments.follow_meta().await;
    assert_eq!(segments.meta_of(name).is_some(), held);
}

// `want`: the segments whose store answers, those whose store failed, and the snapshot segments listed.
#[rstest]
#[case::loaded(false, (1, 0, 1))]
#[case::never_loaded(true, (0, 1, 1))]
#[tokio::test]
async fn info(#[case] down: bool, #[case] want: (usize, usize, usize)) {
    let segments = segments(down);
    segments.follow_meta().await;
    segments.refresh().await;
    let info = segments.info();
    assert_eq!((info.healthy, info.store_error, info.snapshots.len()), want);
}
