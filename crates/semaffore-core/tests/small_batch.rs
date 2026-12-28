//! The answers of a prefetch are the same below and above the size where they are kept by a scan (8).

use std::sync::Arc;
use std::time::Duration;

use rstest::rstest;
use semaffore_config::{Layout, MissingKey, SegmentOnError};
use semaffore_core::{LookupSpec, Normalize, Segments, Trace, default_key};
use semaffore_rules::{SegmentLookup, SegmentState};
use semaffore_testhelpers::{ManualTicker, MemoryStore};
use serde_json::Value;

/// `count` segments; `alice` is a member of the even ones.
fn segments(count: usize) -> Segments {
    let store = Arc::new(MemoryStore::new());
    let mut segments = Segments::new(Arc::new(ManualTicker::default()), 0);
    segments.add_store("v", Arc::<MemoryStore>::clone(&store));
    for at in 0..count {
        let name = format!("s{at}");
        let key = default_key("", &name, Layout::Set);
        store.put_set(&key, &[if at % 2 == 0 { "alice" } else { "bob" }]);
        segments.add_lookup(
            &name,
            LookupSpec {
                connection: "v".to_owned(),
                layout: Layout::Set,
                key,
                missing: MissingKey::NotMember,
                on_error: SegmentOnError::NotMember,
                normalize: Normalize::None,
                ttl: Duration::from_secs(30),
                negative_ttl: Duration::from_secs(5),
                max_entries: 10,
                shards: 1,
                hold: false,
                meta_key: None,
                version_key: None,
                interval: semaffore_core::DEFAULT_VERSION_INTERVAL,
            },
        );
    }
    segments
}

#[rstest]
#[case::one(1)]
#[case::at_the_scan_size(8)]
#[case::one_over_the_scan_size(9)]
#[case::twenty(20)]
#[tokio::test]
async fn answers_are_the_same_below_and_above_a_small_batch(#[case] count: usize) {
    let segments = segments(count);
    let names: Vec<String> = (0..count).map(|at| format!("s{at}")).collect();
    // each pair twice: it is asked and answered once
    let wanted: Vec<(&str, &str)> = names
        .iter()
        .chain(&names)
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
            if at % 2 == 0 {
                SegmentState::Member
            } else {
                SegmentState::NotMember
            }
        })
        .collect();
    assert_eq!(got, want);
}
