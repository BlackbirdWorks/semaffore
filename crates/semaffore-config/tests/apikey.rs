//! The API key never prints and compares by content.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use rstest::rstest;
use semaffore_config::{ApiKey, Bootstrap, Overrides, constant_time_eq};

/// The admin key of the bootstrap row, base64.
const ADMIN_KEY: &str = "cGxhaW4tYWRtaW4=";

#[rstest]
#[case::same("same", "same", true)]
#[case::one_letter_differs("same", "sane", false)]
#[case::a_longer_key_presented("short", "shorter", false)]
#[case::both_empty("", "", true)]
#[case::nothing_configured("", "x", false)]
fn comparison_rows(#[case] configured: &str, #[case] presented: &str, #[case] want: bool) {
    assert_eq!(constant_time_eq(configured, presented), want);
    assert_eq!(
        ApiKey::from(configured.to_owned()) == ApiKey::from(presented.to_owned()),
        want
    );
}

#[rstest]
#[case::display(|key: ApiKey| format!("{key}"))]
#[case::debug(|key: ApiKey| format!("{key:?}"))]
#[case::debug_in_a_list(|key: ApiKey| format!("{:?}", vec![key]))]
fn key_does_not_print(#[case] print: fn(ApiKey) -> String) {
    let text = print(ApiKey::from("not-a-real-value".to_owned()));
    assert!(!text.contains("not-a-real"), "{text}");
}

#[rstest]
fn a_parsed_bootstrap_file_does_not_print_its_admin_key() {
    let key = String::from_utf8(STANDARD.decode(ADMIN_KEY).unwrap()).unwrap();
    let text = format!(
        "version: 2\nconnections:\n  fs: {{type: file, path: flags}}\n\
         flags: {{sources: [{{connection: fs, key: a.json}}]}}\nauth:\n  adminKeys: [{key}]\n"
    );
    let bootstrap = Bootstrap::from_yaml_with(&text, &Overrides::default()).unwrap();
    assert_eq!(bootstrap.auth.admin_keys.len(), 1);
    let printed = format!("{bootstrap:?}");
    assert!(!printed.contains(&key), "{printed}");
}
