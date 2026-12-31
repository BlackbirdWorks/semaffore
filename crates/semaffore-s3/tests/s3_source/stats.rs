//! `S3Stats`: one table for each counter, over one operation of the source.

use crate::common::{answer, server, source};
use rstest::rstest;
use semaffore_core::Source as _;
use semaffore_s3::S3Stats;
use std::sync::mpsc::Receiver;

#[derive(Clone, Copy)]
enum Operation {
    Nothing,
    List,
    Read,
    Head,
    ReadTwice,
}

/// The counters after `operation`, whose first request fails `failures` times, and the requests the server got.
async fn counted(
    operation: Operation,
    failures: usize,
) -> (std::sync::Arc<S3Stats>, Receiver<String>) {
    let mut steps = vec![answer(500, "", ""); failures];
    let body = match operation {
        Operation::List => "<ListBucketResult></ListBucketResult>",
        Operation::Nothing | Operation::Read | Operation::Head | Operation::ReadTwice => "{}",
    };
    steps.extend(vec![answer(200, "ETag: \"e\"\r\n", body); 2]);
    let (endpoint, requests) = server(steps).await;
    let store = source(&endpoint, "").await;
    match operation {
        Operation::Nothing => {}
        Operation::List => drop(store.list("p/").await.unwrap()),
        Operation::Read => drop(store.read("f.json").await.unwrap()),
        Operation::Head => drop(store.head("f.json").await.0.unwrap()),
        Operation::ReadTwice => {
            store.read("f.json").await.unwrap();
            store.read("f.json").await.unwrap();
        }
    }
    (store.stats(), requests)
}

#[rstest]
#[case::nothing_sent(Operation::Nothing, 0)]
#[case::a_listing(Operation::List, 1)]
#[case::a_read(Operation::Read, 0)]
#[tokio::test]
async fn lists(#[case] operation: Operation, #[case] want: u64) {
    assert_eq!(counted(operation, 0).await.0.lists(), want);
}

#[rstest]
#[case::nothing_sent(Operation::Nothing, 0)]
#[case::a_read(Operation::Read, 1)]
#[case::two_reads(Operation::ReadTwice, 2)]
#[tokio::test]
async fn gets(#[case] operation: Operation, #[case] want: u64) {
    assert_eq!(counted(operation, 0).await.0.gets(), want);
}

#[rstest]
#[case::nothing_sent(Operation::Nothing, 0)]
#[case::a_head(Operation::Head, 1)]
#[case::a_read(Operation::Read, 0)]
#[tokio::test]
async fn heads(#[case] operation: Operation, #[case] want: u64) {
    assert_eq!(counted(operation, 0).await.0.heads(), want);
}

#[rstest]
#[case::nothing_sent(0, Operation::Nothing, 0)]
#[case::one_attempt(0, Operation::Read, 1)]
#[case::a_retry_is_a_request(1, Operation::Read, 2)]
#[tokio::test]
async fn the_counters_add_up_to_the_requests_sent(
    #[case] failures: usize,
    #[case] operation: Operation,
    #[case] want: u64,
) {
    let (stats, requests) = counted(operation, failures).await;
    let added = [stats.lists(), stats.gets(), stats.heads(), stats.retries()]
        .into_iter()
        .sum::<u64>();
    let sent = u64::try_from(requests.try_iter().count()).unwrap();
    assert_eq!((sent, added), (want, want));
}

#[rstest]
#[case::nothing_sent(0, Operation::Nothing, 0)]
#[case::answered_at_once(0, Operation::Read, 0)]
#[case::answered_at_the_third_attempt(2, Operation::Read, 2)]
#[tokio::test]
async fn retries(#[case] failures: usize, #[case] operation: Operation, #[case] want: u64) {
    assert_eq!(counted(operation, failures).await.0.retries(), want);
}
