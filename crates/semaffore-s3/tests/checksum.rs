//! The connection key `responseChecksumValidation`, seen in what the S3 client asks of the store.
#![cfg(test)]

pub mod common;

use common::{answer, connection, file_credentials, server, source_of};
use rstest::rstest;
use semaffore_core::Source;

#[rstest]
#[case::not_set("", true)]
#[case::when_supported("    responseChecksumValidation: whenSupported\n", true)]
#[case::when_required("    responseChecksumValidation: whenRequired\n", false)]
#[tokio::test]
async fn the_response_checksum_setting_reaches_the_client(
    #[case] setting: &str,
    #[case] want: bool,
) {
    let (endpoint, requests) = server(vec![answer(200, "ETag: \"e\"\r\n", "{}")]).await;
    let settings = format!("{setting}{}", file_credentials());
    source_of(&connection(&endpoint, &settings))
        .await
        .read("f.json")
        .await
        .unwrap();
    let request = requests.try_recv().unwrap().to_ascii_lowercase();
    assert_eq!(request.contains("x-amz-checksum-mode: enabled"), want);
}
