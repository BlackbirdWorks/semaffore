//! The methods of `S3Source` that no other module of this target has a table for.

use std::sync::Arc;
use std::time::Duration;

use crate::common::{STATIC, answer, connection, server, source};
use crate::held::Seconds;
use jiff::Timestamp;
use rstest::rstest;
use semaffore_config::S3Connection;
use semaffore_core::Source as _;
use semaffore_s3::S3Source;

const LISTING: &str = "<ListBucketResult><Contents><Key>p/a</Key><ETag>e</ETag></Contents>\
    <Contents><Key>p/b</Key><ETag>e</ETag></Contents></ListBucketResult>";
const EMPTY: &str = "<ListBucketResult></ListBucketResult>";

#[rstest]
#[case::two_objects(LISTING, &["p/a", "p/b"])]
#[case::no_object(EMPTY, &[])]
#[tokio::test]
async fn list(#[case] body: &str, #[case] want: &[&str]) {
    let (endpoint, _requests) = server(vec![answer(200, "", body)]).await;
    let found = source(&endpoint, "").await.list("p/").await.unwrap();
    let keys: Vec<String> = found.into_iter().map(|o| o.key).collect();
    assert_eq!(keys, want);
}

#[rstest]
#[case::an_s3_bucket("")]
#[case::a_bucket_with_a_retry_block("    retry: {maxAttempts: 2}\n")]
#[tokio::test]
async fn lists_folders(#[case] settings: &str) {
    assert!(source("http://127.0.0.1:1", settings).await.lists_folders());
}

#[rstest]
#[case::the_size_asked_for(2, "max-keys=2")]
#[case::no_less_than_one(0, "max-keys=1")]
#[case::no_more_than_a_page_of_the_store(5000, "max-keys=1000")]
#[tokio::test]
async fn with_page_size(#[case] size: usize, #[case] want: &str) {
    let (endpoint, requests) = server(vec![answer(200, "", EMPTY)]).await;
    let store = source(&endpoint, "").await.with_page_size(size);
    store.list("p/").await.unwrap();
    let request = requests.try_recv().unwrap();
    let line = request.lines().next().unwrap();
    assert!(
        line.split([' ', '&', '?']).any(|part| part == want),
        "{line}"
    );
}

// the wall clock given dates the end of the wait that the store asks for
#[rstest]
#[case::the_epoch(0)]
#[case::a_later_time(1_893_801_600)]
#[tokio::test]
async fn with_clocks(#[case] now: i64) {
    let (endpoint, _requests) = server(vec![answer(503, "Retry-After: 60\r\n", "")]).await;
    let wall = Timestamp::from_second(now).unwrap();
    let store = source(&endpoint, "    retry: {maxAttempts: 1}\n")
        .await
        .with_clocks(Arc::new(Seconds::default()), Arc::new(move || wall));
    drop(store.list("p/").await);
    let got = store
        .asked_wait()
        .map(|asked| asked.until.duration_since(wall));
    let want = jiff::SignedDuration::try_from(Duration::from_secs(60)).unwrap();
    assert_eq!(got, Some(want));
}

/// A change of a connection with static credentials.
struct Change(fn(&mut S3Connection));

#[rstest]
#[case::a_usable_connection(Change(|_| {}), &[])]
#[case::no_bucket(Change(|c| c.bucket = None), &["NoBucket(\"store\")"])]
#[case::an_empty_bucket(Change(|c| c.bucket = Some(String::new())), &["NoBucket(\"store\")"])]
#[case::every_fault_is_told(
    Change(|c| {
        c.ca_bundle_file = Some("ca.pem".to_owned());
        c.client.insert("retryMode".to_owned(), "legacy".into());
    }),
    &["CaBundle(\"store\")", "RetryMode(\"store\")"]
)]
fn faults(#[case] Change(change): Change, #[case] want: &[&str]) {
    let mut settings = connection("http://127.0.0.1:1", STATIC);
    change(&mut settings);
    let got: Vec<String> = S3Source::faults("store", &settings)
        .iter()
        .map(|fault| format!("{fault:?}"))
        .collect();
    assert_eq!(got, want);
}
