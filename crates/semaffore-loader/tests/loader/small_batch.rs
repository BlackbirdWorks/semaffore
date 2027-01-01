//! The answers of a prefetch are the same below and above the size where they are kept by a scan (8).

use std::sync::Arc;

use rstest::rstest;
use semaffore_config::Layout;
use semaffore_core::{Segments, Trace, default_key};
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::{ManualTicker, MemoryStore, lookup_spec};
use serde_json::Value;

/// `alice` is a member of every second segment of `count`, the last among them: an answer that is lost reads as no
/// member.
const fn member(at: usize, count: usize) -> bool {
    count.saturating_sub(at) % 2 == 1
}

/// `count` segments, with `alice` in those that [`member`] says.
fn segments(count: usize) -> Segments {
    let store = Arc::new(MemoryStore::new());
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", Arc::<MemoryStore>::clone(&store));
    for at in 0..count {
        let name = format!("s{at}");
        let key = default_key("", &name, Layout::Set);
        store.put_set(&key, &[if member(at, count) { "alice" } else { "bob" }]);
        segments.add_lookup(&name, lookup_spec(key));
    }
    segments
}

#[rstest]
#[case::one(1)]
#[case::at_the_scan_size(8)]
#[case::one_over_the_scan_size(9)]
#[case::twenty(20)]
#[tokio::test]
async fn answers_are_the_same_below_and_above_a_small_batch(
    #[case] count: usize,
    // the store that holds the answers is chosen by the number of pairs asked, repeats included: asked once, eight pairs
    // fill the list and nine go to the map; asked twice, five already do
    #[values(1, 2)] times: usize,
) {
    let segments = segments(count);
    let names: Vec<String> = (0..count).map(|at| format!("s{at}")).collect();
    // a pair asked twice is asked of the store and answered once
    let wanted: Vec<(&str, &str)> = std::iter::repeat_n(&names, times)
        .flatten()
        .map(|name| (name.as_str(), "alice"))
        .collect();
    let fetched = segments.prefetch_traced(&wanted, &Trace::off()).await;
    let subject = Value::from("alice");
    let got: Vec<SegmentState> = names
        .iter()
        .map(|name| fetched.answer(name, Some(&subject)).state)
        .collect();
    let want: Vec<SegmentState> = (0..count)
        .map(|at| {
            if member(at, count) {
                SegmentState::Member
            } else {
                SegmentState::NotMember
            }
        })
        .collect();
    assert_eq!(got, want);
}
