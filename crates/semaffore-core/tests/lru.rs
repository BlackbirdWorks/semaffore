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

// `want`: of `a`, `b` and `c`, the ones still held.
#[rstest]
#[case::the_oldest_goes(2, &[Put("a"), Put("b"), Put("c")], "bc")]
#[case::a_read_keeps_an_answer(2, &[Put("a"), Put("b"), Get("a", 1), Put("c")], "ac")]
#[case::a_second_write_keeps_it_and_takes_no_room(2, &[Put("a"), Put("b"), Put("a"), Put("c")], "ac")]
#[case::an_expired_answer_leaves_when_it_is_read(2, &[Put("a"), Put("b"), Get("a", 10), Put("c")], "bc")]
#[case::no_room_holds_nothing(0, &[Put("a")], "")]
fn the_least_recently_used_answer_leaves_a_full_cache(
    #[case] capacity: usize,
    #[case] steps: &[Step],
    #[case] want: &str,
) {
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
