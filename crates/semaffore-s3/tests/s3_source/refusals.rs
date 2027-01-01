//! What S3 answers to a refused listing and to the start-up check, told to the operator.

use crate::common::{answer, connection, file_credentials, source_of};
use rstest::rstest;
use semaffore_core::{Awaited, Check, Class, Source, SourceError};
use semaffore_testhelpers::joined;

/// The address of a server that refuses `times` requests with `status`, `code` and `message`.
async fn scripted(status: u16, code: &str, message: &str, times: usize) -> String {
    let body = if code.is_empty() {
        String::new()
    } else {
        format!("<Error><Code>{code}</Code><Message>{message}</Message></Error>")
    };
    let steps = vec![answer(status, "", &body); times];
    crate::common::server(steps).await.0
}

async fn served(status: u16, code: &str, message: &str, times: usize) -> semaffore_s3::S3Source {
    let endpoint = scripted(status, code, message, times).await;
    source_of(&connection(&endpoint, &file_credentials())).await
}

#[rstest]
#[case::no_such_bucket(
    (404, "NoSuchBucket", "The specified bucket does not exist"),
    "the store refuses the listing (denied): NoSuchBucket: The specified bucket does not exist".to_owned()
)]
#[case::bucket_of_another_region(
    (301, "PermanentRedirect", "The bucket you are attempting to access must be addressed using the specified endpoint."),
    "the store refuses the listing (denied): PermanentRedirect: The bucket you are attempting to access must be addressed using the specified endpoint.".to_owned()
)]
#[case::unknown_access_key(
    (403, "InvalidAccessKeyId", "The AWS Access Key Id you provided does not exist in our records."),
    "the store refuses the listing (denied): InvalidAccessKeyId: The AWS Access Key Id you provided does not exist in our records.".to_owned()
)]
#[case::no_right_without_identity_and_url(
    (403, "AccessDenied", "User arn:aws:sts::123456789012:assumed-role/a/b may not list https://b.s3.example/?X-Amz-Signature=0 at all"),
    "the store refuses the listing (denied): AccessDenied: User [hidden] may not list [hidden] at all".to_owned()
)]
#[case::no_body(
    (403, "", ""),
    "the store refuses the listing (denied): status 403".to_owned()
)]
#[tokio::test]
async fn list_errors(#[case] answered: (u16, &str, &str), #[case] want: String) {
    let (status, code, message) = answered;
    let endpoint = scripted(status, code, message, 1).await;
    let source = source_of(&connection(&endpoint, &file_credentials())).await;
    let refused = source.list("flagsets/").await.unwrap_err();
    assert_eq!(refused.to_string(), want);
}

/// `None`: the connection opens and no answer ever comes, within the request timeout.
#[rstest]
#[case::an_answer_that_is_not_a_listing(Some("not a listing"), "", "service")]
#[case::no_answer_within_the_request_timeout(
    None,
    "    timeouts: {request: 200ms}\n    retry: {maxAttempts: 1}\n",
    "timeout"
)]
#[tokio::test]
async fn list_unusable_answers(
    #[case] body: Option<&str>,
    #[case] settings: &str,
    #[case] want: &'static str,
) {
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = match body {
        Some(body) => crate::common::server(vec![answer(200, "", body)]).await.0,
        None => format!("http://{}", silent.local_addr().unwrap()),
    };
    let settings = format!("{settings}{}", file_credentials());
    let source = source_of(&connection(&endpoint, &settings)).await;
    let got = source.list("flagsets/").await;
    assert_eq!(got, Err(SourceError::failed(want)));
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

/// What a compatible store quotes in the message of a refusal: a key id in lower case, a bare host or address. The
/// words around it, file names and actions stay.
#[rstest]
#[case::a_key_id_in_lower_case(joined("akia abcd 2345 efgh 6789"), true)]
#[case::a_long_word("internationalization".to_owned(), false)]
#[case::an_ipv4_address("10.1.2.3".to_owned(), true)]
#[case::an_ipv4_address_and_port("10.1.2.3:9000.".to_owned(), true)]
#[case::an_ipv6_address("fd00::1".to_owned(), true)]
#[case::an_ipv6_address_and_port("[fd00::1]:9000".to_owned(), true)]
#[case::a_host("s3.store.internal".to_owned(), true)]
#[case::a_host_and_port("minio:9000".to_owned(), true)]
#[case::a_host_before_a_path("store.example.net/bucket".to_owned(), true)]
#[case::a_host_after_a_name("host='minio.svc',".to_owned(), true)]
#[case::between_backticks("`host:9000`".to_owned(), true)]
#[case::between_square_brackets("[store.internal]".to_owned(), true)]
#[case::between_braces("{10.1.2.3}".to_owned(), true)]
#[case::after_an_at_sign("user@store.internal".to_owned(), true)]
#[case::an_action("s3:ListBucket".to_owned(), false)]
#[case::a_file_name("flagsets/a.goff.yaml".to_owned(), false)]
#[case::a_number("2.5".to_owned(), false)]
#[tokio::test]
async fn list_hides(#[case] quoted: String, #[case] hidden: bool) {
    let message = format!("no right for {quoted} here");
    let source = served(403, "AccessDenied", &message, 1).await;
    let refused = source.list("flagsets/").await.unwrap_err();
    let told = if hidden { "[hidden]" } else { &quoted };
    assert_eq!(
        refused.to_string(),
        format!("the store refuses the listing (denied): AccessDenied: no right for {told} here")
    );
}
