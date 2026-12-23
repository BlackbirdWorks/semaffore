//! Which answers the segment cache keeps: the bound, least recently used out first, and the time to live.

use std::time::Duration;

use semaffore_core::segments::Lru;
use semaffore_rules::SegmentState;

#[test]
fn the_least_recently_used_answer_leaves_a_full_cache() {
    enum Step {
        Put(&'static str),
        /// A read at this second.
        Get(&'static str, u64),
    }
    use Step::{Get, Put};
    struct Case {
        name: &'static str,
        capacity: usize,
        steps: &'static [Step],
        /// Of `a`, `b` and `c`, the ones still held.
        want: &'static str,
    }
    let cases = [
        Case {
            name: "the oldest goes",
            capacity: 2,
            steps: &[Put("a"), Put("b"), Put("c")],
            want: "bc",
        },
        Case {
            name: "a read keeps an answer",
            capacity: 2,
            steps: &[Put("a"), Put("b"), Get("a", 1), Put("c")],
            want: "ac",
        },
        Case {
            name: "a second write keeps it and takes no room",
            capacity: 2,
            steps: &[Put("a"), Put("b"), Put("a"), Put("c")],
            want: "ac",
        },
        Case {
            name: "an expired answer leaves when it is read",
            capacity: 2,
            steps: &[Put("a"), Put("b"), Get("a", 10), Put("c")],
            want: "bc",
        },
        Case {
            name: "no room holds nothing",
            capacity: 0,
            steps: &[Put("a")],
            want: "",
        },
    ];
    for case in cases {
        let mut cache = Lru::new(case.capacity);
        for step in case.steps {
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
        assert_eq!(got, case.want, "{}", case.name);
        assert_eq!(held, case.want.len(), "{}", case.name);
    }
}
