//! The keys of a `credentials` block that depend on its type.

use rstest::rstest;
use semaffore_config::ConfigError;

// Go `connection.Credentials`: `stsEndpoint` is the token service of `assumeRole` and `webIdentity`, an HTTP URL
/// `refused` is the path of the refusal; `None` when the file is read.
#[rstest]
#[case::an_assumed_role(
    "{type: assumeRole, roleArn: r, stsEndpoint: 'https://sts.example.com'}",
    None
)]
#[case::web_identity(
    "{type: webIdentity, roleArn: r, tokenFile: /t, stsEndpoint: 'http://h:1'}",
    None
)]
#[case::not_a_url(
    "{type: assumeRole, roleArn: r, stsEndpoint: sts.example.com}",
    Some("connections.store.credentials.stsEndpoint")
)]
#[case::the_chain_asks_no_token_service_of_its_own(
    "{type: chain, stsEndpoint: 'https://sts.example.com'}",
    Some("connections.store.credentials.stsEndpoint")
)]
fn sts_endpoint_is_an_http_url_of_the_types_that_ask_the_token_service(
    #[case] credentials: &str,
    #[case] refused: Option<&str>,
) {
    let yaml = format!(
        "version: 2\nconnections:\n  store:\n    type: s3\n    bucket: b\n    region: us-east-1\n    \
         credentials: {credentials}\nflags:\n  apiKeys: []\n  sources:\n    - {{connection: store, key: f.json}}\n"
    );
    let got = match semaffore_testhelpers::bootstrap(&yaml) {
        Ok(_) => None,
        Err(ConfigError::Invalid { path, .. }) => Some(path),
        Err(other) => panic!("{other:?}"),
    };
    assert_eq!(got.as_deref(), refused);
}
