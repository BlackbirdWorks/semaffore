//! Which answers the segment cache keeps: the bound, least recently used out first, and the time to live.

use std::time::Duration;

use rstest::rstest;
use semaffore_core::Lru;
use semaffore_rules::SegmentState;

enum Step {
    Put(&'static str),
    /// A read at this second.
    Get(&'static str, u64),
}
use Step::{Get, Put};

// `want`: Of `a`, `b` and `c`, the ones still held.
#[rstest]
#[case::the_oldest_goes(2, &[Put("a"), Put("b"), Put("c")], "bc")]
#[case::a_read_keeps_an_answer(2, &[Put("a"), Put("b"), Get("a", 1), Put("c")], "ac")]
#[case::a_second_write_keeps_it_and_takes_no_room(2, &[Put("a"), Put("b"), Put("a"), Put("c")], "ac")]
#[case::an_expired_answer_leaves_when_it_is_read(2, &[Put("a"), Put("b"), Get("a", 10), Put("c")], "bc")]
#[case::no_room_holds_nothing(0, &[Put("a")], "")]
fn put(#[case] capacity: usize, #[case] steps: &[Step], #[case] want: &str) {
    let mut cache = Lru::new(capacity);
    for step in steps {
        match *step {
            Put(id) => cache.put(
                id,
                SegmentState::Member,
                Duration::ZERO,
                Duration::from_secs(10),
            ),
            Get(id, at) => {
                cache.get(id, Duration::from_secs(at));
            }
        }
    }
    let held = cache.len();
    let got: String = ["a", "b", "c"]
        .into_iter()
        .filter(|id| cache.get(id, Duration::ZERO).is_some())
        .collect();
    assert_eq!((got.as_str(), held), (want, want.len()));
}

/// A cache of `capacity` that holds `a` as a member for 10 seconds.
fn with_a(capacity: usize) -> Lru {
    let mut cache = Lru::new(capacity);
    cache.put(
        "a",
        SegmentState::Member,
        Duration::ZERO,
        Duration::from_secs(10),
    );
    cache
}

// `held`: whether an answer put at once is held.
#[rstest]
#[case::room_for_none(0, false)]
#[case::room_for_one(1, true)]
#[case::more_than_can_be_allocated(usize::MAX, true)]
fn new(#[case] capacity: usize, #[case] held: bool) {
    assert_eq!(!with_a(capacity).is_empty(), held);
}

#[rstest]
#[case::within_its_time("a", 9, Some(SegmentState::Member))]
#[case::at_the_end_of_its_time("a", 10, None)]
#[case::another_id("b", 0, None)]
fn get(#[case] id: &str, #[case] at: u64, #[case] want: Option<SegmentState>) {
    assert_eq!(with_a(2).get(id, Duration::from_secs(at)), want);
}

#[rstest]
#[case::one_answer(&[])]
#[case::two_answers(&["b"])]
fn clear(#[case] more: &[&str]) {
    let mut cache = with_a(2);
    for id in more {
        cache.put(
            id,
            SegmentState::Member,
            Duration::ZERO,
            Duration::from_secs(10),
        );
    }

    cache.clear();

    assert_eq!((cache.len(), cache.get("a", Duration::ZERO)), (0, None));
}

#[rstest]
#[case::nothing(&[], 0)]
#[case::two_ids(&["a", "b"], 2)]
#[case::one_id_twice(&["a", "a"], 1)]
fn len(#[case] ids: &[&str], #[case] want: usize) {
    let mut cache = Lru::new(4);
    for id in ids {
        cache.put(
            id,
            SegmentState::NotMember,
            Duration::ZERO,
            Duration::from_secs(1),
        );
    }
    assert_eq!(cache.len(), want);
}

#[rstest]
#[case::nothing_put(false, true)]
#[case::one_put(true, false)]
fn is_empty(#[case] put: bool, #[case] want: bool) {
    let cache = if put { with_a(1) } else { Lru::new(1) };
    assert_eq!(cache.is_empty(), want);
}
