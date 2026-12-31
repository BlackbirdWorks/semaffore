//! What the background work reads and what `/info` tells of it: `refresh`, `follow_meta`, `meta_of` and `info`.

use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{Segments, SnapshotSpec, Store, meta_key};
use semaffore_testhelpers::{ManualTicker, MemoryStore};

use crate::snapshot;

/// The snapshot segment `n`, whose writer announced version 3, over a store that is down or not.
fn segments(down: bool) -> Segments {
    let store = Arc::new(MemoryStore::new());
    store.put_set("set", &["alice"]);
    store.put_meta(&meta_key("", "n"), semaffore_testhelpers::announced(3));
    store.set_down(down);
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", store as Arc<dyn Store>);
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

// A segment whose set was not read for want of its metadata is read once that is followed.
#[rstest]
#[case::the_store_answers(false, Some(3))]
#[case::the_store_is_down(true, None)]
#[tokio::test]
async fn follow_meta(#[case] down: bool, #[case] want: Option<i64>) {
    let segments = segments(down);
    segments.follow_meta().await;
    let version = segments.meta_of("n").and_then(|held| held.meta.version);
    assert_eq!(version, want);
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
