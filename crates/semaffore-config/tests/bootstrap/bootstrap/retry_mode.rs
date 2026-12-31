//! `client.retryMode` of an S3 connection: standard (default) or adaptive, anything else is refused when the client is built
//! (as semaphore does: the file loads, the start fails; see `refused_config.rs` of the relay crate).

use rstest::rstest;
use semaffore_config::{Bootstrap, ConfigError};

fn with_client(client: &str) -> Result<Bootstrap, ConfigError> {
    semaffore_testhelpers::bootstrap(&format!(
        "version: 2\nconnections:\n  s3: {{type: s3, region: us-east-1, bucket: b, client: {client}}}\nflagSets:\n  sources:\n    - {{connection: s3, prefix: sets/}}\n"
    ))
}

#[rstest]
#[case::none("{}", None)]
#[case::standard("{retryMode: standard}", None)]
// `TestFactory_Set_ClientSectionRefused`: the switch has a "" case
#[case::empty_is_the_default("{retryMode: \"\"}", None)]
#[case::adaptive("{retryMode: adaptive}", None)]
#[case::null_is_the_default("{retryMode: null}", None)]
#[case::unknown_loads_and_the_build_refuses_it("{retryMode: bogus}", None)]
#[case::not_a_string_loads_and_the_build_refuses_it("{retryMode: 3}", None)]
fn from_yaml_with_a_file_with_any_retry_mode_loads(
    #[case] client: &str,
    #[case] want: Option<&str>,
) {
    let got = with_client(client).err().map(|e| e.to_string());
    assert_eq!(got.as_deref(), want);
}
