//! What S3 answers to a refused listing and to the start-up check, told to the operator.
#![cfg(test)]

pub mod common;

use common::{answer, connection, file_credentials, source_of};
use rstest::rstest;
use semaffore_core::{Awaited, Check, Class, Source};

async fn served(status: u16, code: &str, message: &str, times: usize) -> semaffore_s3::S3Source {
    let body = if code.is_empty() {
        String::new()
    } else {
        format!("<Error><Code>{code}</Code><Message>{message}</Message></Error>")
    };
    let steps = vec![answer(status, "", &body); times];
    let endpoint = common::server(steps).await.0;
    source_of(&connection(&endpoint, &file_credentials())).await
}

#[rstest]
#[case::no_such_bucket(
    404,
    "NoSuchBucket",
    "The specified bucket does not exist",
    "the store refuses the listing (denied): NoSuchBucket: The specified bucket does not exist"
)]
#[case::bucket_of_another_region(
    301,
    "PermanentRedirect",
    "The bucket you are attempting to access must be addressed using the specified endpoint.",
    "the store refuses the listing (denied): PermanentRedirect: The bucket you are attempting to access must be addressed using the specified endpoint."
)]
#[case::unknown_access_key(
    403,
    "InvalidAccessKeyId",
    "The AWS Access Key Id you provided does not exist in our records.",
    "the store refuses the listing (denied): InvalidAccessKeyId: The AWS Access Key Id you provided does not exist in our records."
)]
#[case::no_right_without_identity_and_url(
    403,
    "AccessDenied",
    "User arn:aws:sts::123456789012:assumed-role/a/b may not list https://b.s3.example/?X-Amz-Signature=0 at all",
    "the store refuses the listing (denied): AccessDenied: User [hidden] may not list [hidden] at all"
)]
#[case::no_body(403, "", "", "the store refuses the listing (denied): status 403")]
#[tokio::test]
async fn list(#[case] status: u16, #[case] code: &str, #[case] message: &str, #[case] want: &str) {
    let source = served(status, code, message, 1).await;
    let refused = source.list("flagsets/").await.unwrap_err();
    assert_eq!(refused.to_string(), want);
}

#[rstest]
#[case::passed(200, "", Check::Passed)]
#[case::no_such_bucket(404, "", Check::Failed(Class::NotFound, ""))]
#[case::bucket_of_another_region(301, "", Check::Failed(Class::NotFound, ""))]
#[case::refused_identity(403, "", Check::Failed(Class::Permission, ""))]
#[case::unsigned(401, "", Check::Failed(Class::Auth, ""))]
#[case::other(400, "", Check::Failed(Class::Other, ""))]
#[tokio::test]
async fn check(#[case] status: u16, #[case] code: &str, #[case] want: Check) {
    let source = served(status, code, "", 1).await;
    assert_eq!(source.check().await, want);
}
