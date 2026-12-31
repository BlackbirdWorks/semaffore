//! `Segments::prefetch_traced`, `prefetch_terms_traced`, `Prefetched::tally` and `SegmentTally::add`.

use std::collections::BTreeMap;
use std::future::pending;
use std::sync::Arc;

use rstest::rstest;
use semaffore_core::{
    BoxFuture, Class, Command, Members, MetaRead, Reply, SegmentSetup, Store, StoreError, Trace,
};

/// A store that answers each command with the next of its failures.
struct Failing([StoreError; 2]);

impl Store for Failing {
    fn round_trip<'a>(
        &'a self,
        commands: &'a [Command],
    ) -> BoxFuture<'a, Result<Vec<Result<Reply, StoreError>>, StoreError>> {
        let replies = self
            .0
            .iter()
            .take(commands.len())
            .cloned()
            .map(Err)
            .collect();
        Box::pin(async { Ok(replies) })
    }

    fn members<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<Members>, StoreError>> {
        Box::pin(pending())
    }

    fn size<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<usize>, StoreError>> {
        Box::pin(pending())
    }

    fn metadata<'a>(
        &'a self,
        _keys: &'a [String],
    ) -> BoxFuture<'a, Result<Vec<MetaRead>, StoreError>> {
        Box::pin(pending())
    }

    fn version<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(pending())
    }
}

/// Go (`LookupError.Class` is the most severe class): a timeout of any command is the timeout of the call, whatever
/// failed before it.
#[rstest]
#[case::timeout_first([StoreError::Timeout, StoreError::Unavailable])]
#[case::timeout_last([StoreError::Unavailable, StoreError::Timeout])]
#[tokio::test]
async fn prefetch_traced_timeout_class(#[case] failures: [StoreError; 2]) {
    let store: Arc<dyn Store> = Arc::new(Failing(failures));
    let setup = SegmentSetup {
        stores: BTreeMap::from([("a".to_owned(), store)]),
        ..semaffore_testhelpers::segment_setup()
    };
    let yaml = "segments:\n  - {name: s, connection: a, mode: lookup, lru: {hold: false}}\n  - {name: t, connection: a, mode: lookup, lru: {hold: false}}\n";
    let segments = setup.build(
        &semaffore_testhelpers::segments_document(&semaffore_testhelpers::segments_file(yaml))
            .unwrap()
            .segments,
    );
    let tally = segments
        .prefetch_traced(&[("s", "u"), ("t", "u")], &Trace::off())
        .await
        .tally();
    assert_eq!(
        (tally.timed_out, tally.error_class),
        (true, Some(Class::Timeout))
    );
}
