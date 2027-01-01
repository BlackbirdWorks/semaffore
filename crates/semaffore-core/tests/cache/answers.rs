//! Which answers a lookup segment holds: the bound, least recently used out first, the time to live, and that a
//! change of version drops them.

use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_core::{LookupSpec, Segments, Trace, meta_key};
use semaffore_testhelpers::{
    ManualTicker, MemoryStore, ScriptedStore, StoreCall, announced, lookup_spec, segment_stats,
};

const SHORT: Duration = Duration::from_secs(5);
const LONG: Duration = Duration::from_secs(3600);

/// One lookup segment `s` over a store whose set holds `a`.
fn rig(
    spec: impl FnOnce(LookupSpec) -> LookupSpec,
) -> (Segments, Arc<MemoryStore>, Arc<ManualTicker>) {
    let store = Arc::new(MemoryStore::new());
    store.put_set("set", &["a"]);
    let clock = Arc::new(ManualTicker::default());
    let mut segments = Segments::new(Arc::<ManualTicker>::clone(&clock), 0);
    segments.add_store("v", Arc::<MemoryStore>::clone(&store));
    segments.add_lookup("s", spec(lookup_spec("set".to_owned())));
    (segments, store, clock)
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
    let (segments, store, _) = rig(|spec| LookupSpec {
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
    let (segments, store, clock) = rig(|spec| LookupSpec {
        ttl,
        negative_ttl,
        ..spec
    });
    ask(&segments, kept).await;
    ask(&segments, expiring).await;
    clock.advance(Duration::from_millis(4999));
    ask(&segments, expiring).await;
    assert_eq!(store.calls(), 2, "inside its time to live");
    clock.advance(Duration::from_millis(1));
    ask(&segments, expiring).await;
    ask(&segments, kept).await;
    assert_eq!(store.calls(), 3);
}

// The store call takes 2 s of the ticker, and the answer still expires 5 s after it was asked for.
#[rstest]
#[case::a_member(SHORT, LONG, "a")]
#[case::a_non_member(LONG, SHORT, "b")]
#[tokio::test]
async fn an_answer_expires_counted_from_the_ask(
    #[case] ttl: Duration,
    #[case] negative_ttl: Duration,
    #[case] id: &str,
) {
    let store = Arc::new(ScriptedStore::new());
    store.data().put_set("set", &["a"]);
    let clock = Arc::new(ManualTicker::default());
    let mut segments = Segments::new(Arc::<ManualTicker>::clone(&clock), 0);
    segments.add_store("v", Arc::<ScriptedStore>::clone(&store));
    let spec = LookupSpec {
        ttl,
        negative_ttl,
        ..lookup_spec("set".to_owned())
    };
    segments.add_lookup("s", spec);
    let hold = store.hold_next_answer(StoreCall::RoundTrip);
    let slow_reply = async {
        assert!(hold.arrived(1).await);
        clock.advance(Duration::from_secs(2));
        hold.release(1);
    };
    tokio::join!(ask(&segments, id), slow_reply);
    clock.advance(Duration::from_millis(2999));
    ask(&segments, id).await;
    assert_eq!(
        store.calls(StoreCall::RoundTrip),
        1,
        "inside its time to live"
    );
    clock.advance(Duration::from_millis(1));
    ask(&segments, id).await;
    assert_eq!(store.calls(StoreCall::RoundTrip), 2);
}

// `want`: the entries held after the writer announced `then`, and the round trips once `a` was asked again.
#[rstest]
#[case::the_same_version_keeps_them(1, (1, 1))]
#[case::a_new_version_drops_them(2, (0, 2))]
#[tokio::test]
async fn a_change_of_version(#[case] then: i64, #[case] want: (u64, u64)) {
    let (segments, store, _) = rig(|spec| LookupSpec {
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
