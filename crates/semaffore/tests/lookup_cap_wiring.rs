//! `segments.resolver.default.concurrency`, from the bootstrap file to the lookups a busy store gets.

#![cfg(test)]

#[path = "common/from_bootstrap.rs"]
pub mod from_bootstrap;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use from_bootstrap::from_bootstrap;
use rstest::rstest;
use semaffore_core::{Store, Trace, connection_counts};
use semaffore_testhelpers::SwitchStore;

/// The calls that three lookups at once make and the lookups refused, in a relay started with this `default`.
async fn calls(default: &str, admitted: u32) -> (usize, u64) {
    let yaml = format!(
        "version: 2\nconnections:\n  v: {{type: valkey, addresses: [\"127.0.0.1:1\"]}}\n  one: {{type: file, path: .}}\nflagSets:\n  sources:\n    - {{connection: one, prefix: src/}}\nsegments:\n  resolver:\n    default: {default}\n"
    );
    let bootstrap = semaffore_testhelpers::bootstrap(&yaml).unwrap();
    let mut setup = from_bootstrap(&bootstrap, &|_| None)
        .await
        .unwrap()
        .segment_setup;
    let store = Arc::new(SwitchStore::silent());
    let silent: Arc<dyn Store> = Arc::<SwitchStore>::clone(&store);
    setup.stores.insert("v".to_owned(), silent);
    let definitions = "segments:\n  - {name: looked, connection: v, mode: lookup}\n";
    let segments = Arc::new(
        setup.build(
            &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(
                definitions,
            ))
            .unwrap()
            .segments,
        ),
    );
    for id in ["a", "b", "c"] {
        let off = Trace::off();
        let wanted = [("looked", id)];
        let mut asked = std::pin::pin!(segments.prefetch_traced(&wanted, &off));
        // one poll: the call is admitted or refused, and the request then leaves
        tokio::select! {
            biased;
            _ = &mut asked => {}
            () = std::future::ready(()) => {}
        }
    }
    store.began.acquire_many(admitted).await.unwrap().forget();
    let refused = connection_counts([&segments])["v"].refused;
    (store.calls.load(Ordering::SeqCst), refused)
}

#[rstest]
#[case::no_setting("{}", (3, 0))]
#[case::no_limit("{concurrency: {limit: 0}}", (3, 0))]
#[case::a_limit_of_two("{concurrency: {limit: 2}}", (2, 1))]
#[tokio::test]
async fn the_concurrency_limit_of_the_bootstrap_file_reaches_the_lookups(
    #[case] default: &str,
    #[case] want: (usize, u64),
) {
    let admitted = u32::try_from(want.0).unwrap();
    assert_eq!(calls(default, admitted).await, want);
}
