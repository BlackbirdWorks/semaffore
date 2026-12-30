//! `segments.resolver.default.breaker`, from the bootstrap file to the calls a failing store gets.

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::sync::Arc;

use from_bootstrap::from_bootstrap;
use rstest::rstest;
use semaffore_core::{Store, Trace};
use semaffore_testhelpers::MemoryStore;

/// The calls that eight lookups against a failing store make, in a relay started with this `breaker`.
async fn calls(breaker: &str) -> u64 {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:1\"]}}\n  one: {{type: file, path: .}}\nflagSets:\n  sources:\n    - {{connection: one, prefix: src/}}\nsegments:\n  resolver:\n    default: {breaker}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let mut setup = from_bootstrap(&bootstrap, &|_| None)
        .await
        .unwrap()
        .segment_setup;
    let store = Arc::new(MemoryStore::new());
    store.set_down(true);
    let failing: Arc<dyn Store> = Arc::<MemoryStore>::clone(&store);
    setup.stores.insert("v".to_owned(), failing);
    let definitions =
        "segments:\n  - {name: looked, connection: v, mode: lookup, lru: {enabled: false}}\n";
    let segments = setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(
            definitions,
        ))
        .unwrap()
        .segments,
    );
    segments.follow_meta().await;
    for id in ["a", "b", "c", "d", "e", "f", "g", "h"] {
        segments
            .prefetch_traced(&[("looked", id)], &Trace::off())
            .await;
    }
    store.calls()
}

#[rstest]
#[case::no_setting("{}", 5)]
#[case::two_failures("{breaker: {failures: 2, cooldown: 1h}}", 2)]
// the cool-down has passed by the next lookup, which probes
#[case::a_cool_down_that_is_over_at_once("{breaker: {failures: 1, cooldown: 1ns}}", 8)]
#[case::disabled("{breaker: {enabled: false, failures: 1}}", 8)]
#[tokio::test]
async fn the_breaker_settings_of_the_bootstrap_file_reach_the_breaker(
    #[case] breaker: &str,
    #[case] want: u64,
) {
    assert_eq!(calls(breaker).await, want);
}
