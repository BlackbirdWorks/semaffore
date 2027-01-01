//! Which answers a lookup segment holds: the bound, least recently used out first, the time to live, and that a
//! change of version drops them. The time to live runs on the cache's own clock, which no test can move: a row that
//! needs an answer to expire gives it a short one and asks until the store is asked again.

use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{LookupSpec, Segments, Trace, meta_key};
use semaffore_testhelpers::{
    ManualTicker, MemoryStore, announced, lookup_spec, segment_stats, wait_until,
};

const SHORT: Duration = Duration::from_millis(50);
const LONG: Duration = Duration::from_secs(3600);

/// One lookup segment `s` over a store whose set holds `a`.
fn rig(spec: impl FnOnce(LookupSpec) -> LookupSpec) -> (Segments, Arc<MemoryStore>) {
    let store = Arc::new(MemoryStore::new());
    store.put_set("set", &["a"]);
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", Arc::<MemoryStore>::clone(&store));
    segments.add_lookup("s", spec(lookup_spec("set".to_owned())));
    (segments, store)
}

/// Ask for `id`, and have the cache do its pending work, so that the order of use is the order of the asks.
async fn ask(segments: &Segments, id: &str) {
    segments.prefetch_traced(&[("s", id)], &Trace::off()).await;
    let _ = segment_stats(segments);
}

// `want`: the store calls and the entries held after the asks.
#[rstest]
#[case::a_second_ask_is_answered_from_memory(2, &["a", "a"], (1, 1))]
#[case::a_non_member_is_held_too(2, &["b", "b"], (1, 1))]
#[case::the_bound_holds(2, &["a", "b", "c"], (3, 2))]
#[case::the_least_recently_used_goes(2, &["a", "b", "c", "a"], (4, 2))]
#[case::a_read_keeps_an_answer(2, &["a", "b", "a", "c", "a"], (3, 2))]
#[case::no_room_holds_nothing(0, &["a", "a"], (2, 0))]
#[case::a_bound_beyond_memory_allocates_nothing_up_front(usize::MAX, &["a", "a"], (1, 1))]
#[tokio::test]
async fn held(#[case] max_entries: usize, #[case] asks: &[&str], #[case] want: (u64, u64)) {
    let (segments, store) = rig(|spec| LookupSpec {
        max_entries,
        negative_ttl: LONG,
        ..spec
    });
    for id in asks {
        ask(&segments, id).await;
    }
    assert_eq!((store.calls(), segment_stats(&segments).entries), want);
}

// `expiring` is asked again once its time is over; `kept`, of the other time to live, is still held then.
#[rstest]
#[case::a_member_after_the_ttl(SHORT, LONG, "a", "b")]
#[case::a_non_member_after_the_negative_ttl(LONG, SHORT, "b", "a")]
#[tokio::test]
async fn an_answer_expires(
    #[case] ttl: Duration,
    #[case] negative_ttl: Duration,
    #[case] expiring: &str,
    #[case] kept: &str,
) {
    let (segments, store) = rig(|spec| LookupSpec {
        ttl,
        negative_ttl,
        ..spec
    });
    ask(&segments, kept).await;
    ask(&segments, expiring).await;
    let asked_again = wait_until(Duration::from_millis(1), async || {
        ask(&segments, expiring).await;
        store.calls() > 2
    })
    .await;
    assert!(asked_again);
    let calls = store.calls();
    ask(&segments, kept).await;
    assert_eq!(store.calls(), calls);
}

// `want`: the entries held after the writer announced `then`, and the round trips once `a` was asked again.
#[rstest]
#[case::the_same_version_keeps_them(1, (1, 1))]
#[case::a_new_version_drops_them(2, (0, 2))]
#[tokio::test]
async fn a_change_of_version(#[case] then: i64, #[case] want: (u64, u64)) {
    let (segments, store) = rig(|spec| LookupSpec {
        meta_key: Some(meta_key("", "s")),
        ..spec
    });
    store.put_meta(&meta_key("", "s"), announced(1));
    segments.follow_meta().await;
    ask(&segments, "a").await;
    store.put_meta(&meta_key("", "s"), announced(then));
    segments.follow_meta().await;
    let entries = segment_stats(&segments).entries;
    ask(&segments, "a").await;
    assert_eq!((entries, segment_stats(&segments).round_trips), want);
}
