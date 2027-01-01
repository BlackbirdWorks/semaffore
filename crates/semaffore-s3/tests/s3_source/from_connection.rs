//! `S3Source::from_connection`: the source of an `s3` connection and its request limit.

use std::sync::Arc;

use rstest::rstest;
use semaffore_config::S3Connection;
use semaffore_core::{Monotonic, PassTrace};
use semaffore_s3::{S3BuildError, S3Source};

#[rstest]
#[case::no_limit("{region: r, bucket: b}", Some(false))]
#[case::a_limit("{region: r, bucket: b, maxRequestsPerSecond: 5}", Some(true))]
#[case::a_limit_of_zero_is_none("{region: r, bucket: b, maxRequestsPerSecond: 0}", Some(false))]
#[case::what_connect_refuses("{region: r, bucket: b, caBundleFile: c}", None)]
#[tokio::test]
async fn from_connection(#[case] yaml: &str, #[case] want: Option<bool>) {
    let connection: S3Connection = semaffore_config::yaml::from_str(yaml).unwrap();
    let got = S3Source::from_connection(
        "one",
        &connection,
        &PassTrace::default(),
        &|_| None,
        Arc::new(Monotonic::start()),
    )
    .await;
    match want {
        Some(limited) => assert_eq!(got.map(|(_, limit)| limit.is_some()).ok(), Some(limited)),
        None => assert!(
            matches!(got, Err(S3BuildError::CaBundle(..))),
            "{:?}",
            got.err()
        ),
    }
}
