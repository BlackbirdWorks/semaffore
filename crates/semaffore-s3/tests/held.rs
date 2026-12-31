//! What the S3 source keeps: nothing of an object it read, and of a listing the request limit cut only while the place
//! is named.
#![cfg(test)]

pub mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use common::{answer, connection, file_credentials, server, source_of};
use rstest::rstest;
use semaffore_core::{Elapsed, Limit, Source, SourceError};

/// A source keeps no body, so no later read can name the version of an earlier one (Go's store gets the known `ETag`
/// from its caller): a read of a key read before, or of one that replaced it, asks for the whole object.
#[rstest]
#[tokio::test]
async fn a_read_keeps_nothing_of_the_object() {
    let steps = ["v1", "v1", "v2"].map(|body| answer(200, &format!("ETag: \"{body}\"\r\n"), body));
    let (endpoint, requests) = server(steps.to_vec()).await;
    let source = source_of(&connection(&endpoint, &file_credentials())).await;
    let mut bodies = Vec::new();
    for _ in 0..3 {
        bodies.push(source.read("f.json").await.unwrap().body);
    }
    let conditional: Vec<bool> = requests
        .try_iter()
        .map(|request| request.to_ascii_lowercase().contains("if-none-match"))
        .collect();
    assert_eq!(
        (conditional, bodies),
        (
            vec![false; 3],
            vec![b"v1".to_vec(), b"v1".to_vec(), b"v2".to_vec()]
        )
    );
}

/// Seconds that a test counts.
#[derive(Clone, Default)]
struct Seconds(Arc<AtomicU64>);

impl Elapsed for Seconds {
    fn elapsed(&self) -> Duration {
        Duration::from_secs(self.0.load(Ordering::SeqCst))
    }
}

/// `want`: whether the second listing goes on from the second page.
#[rstest]
#[case::the_place_is_still_named(false, true)]
#[case::the_place_is_named_no_more(true, false)]
#[tokio::test]
async fn a_listing_that_was_cut_is_forgotten_with_its_place(
    #[case] forget: bool,
    #[case] want: bool,
) {
    const FIRST: &str = "<ListBucketResult><IsTruncated>true</IsTruncated><Contents><Key>p/a</Key>\
        <ETag>e</ETag></Contents><NextContinuationToken>1</NextContinuationToken></ListBucketResult>";
    const LAST: &str = "<ListBucketResult></ListBucketResult>";
    let (endpoint, requests) =
        server([FIRST, LAST].map(|body| answer(200, "", body)).to_vec()).await;
    let seconds = Seconds::default();
    let limit = Arc::new(Limit::new(1, Arc::new(seconds.clone())));
    let settings = connection(&endpoint, &file_credentials());
    let source = source_of(&settings).await.with_limit(limit);
    assert_eq!(source.list("p/").await.err(), Some(SourceError::Throttled));
    if forget {
        source.forget_listing("p/");
    }
    seconds.0.fetch_add(1, Ordering::SeqCst);
    source.list("p/").await.unwrap();
    let resumed: Vec<bool> = requests
        .try_iter()
        .map(|request| request.contains("continuation-token"))
        .collect();
    assert_eq!(resumed, [false, want]);
}
