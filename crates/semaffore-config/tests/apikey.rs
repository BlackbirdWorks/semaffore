//! The API key never prints and compares by content.

#![cfg(test)]

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use rstest::rstest;
use semaffore_config::{ApiKey, Bootstrap, Overrides};

/// The admin key of the bootstrap row, base64.
const ADMIN_KEY: &str = "cGxhaW4tYWRtaW4=";

#[rstest]
#[case::same("same", "same", true)]
#[case::one_letter_differs("same", "sane", false)]
#[case::a_longer_key_presented("short", "shorter", false)]
#[case::both_empty("", "", true)]
#[case::nothing_configured("", "x", false)]
fn constant_time_eq(#[case] configured: &str, #[case] presented: &str, #[case] want: bool) {
    assert_eq!(
        semaffore_config::constant_time_eq(configured, presented),
        want
    );
    assert_eq!(
        ApiKey::from(configured.to_owned()) == ApiKey::from(presented.to_owned()),
        want
    );
}

#[rstest]
#[case::a_key("some words")]
#[case::nothing("")]
#[case::text_is_kept_as_it_is(" two  é ")]
fn expose(#[case] text: &str) {
    assert_eq!(ApiKey::from(text.to_owned()).expose(), text);
}

/// What a key was printed as, and the text that must not be in it.
fn printed(print: fn(ApiKey) -> String) -> (String, String) {
    let text = "not-a-real-value".to_owned();
    // not even the start of the key may be shown
    (print(ApiKey::from(text)), "not-a-real".to_owned())
}

/// The same for the admin key of a parsed bootstrap file.
fn printed_in_a_bootstrap() -> (String, String) {
    let key = String::from_utf8(STANDARD.decode(ADMIN_KEY).unwrap()).unwrap();
    let text = format!(
        "version: 2\nconnections:\n  fs: {{type: file, path: flags}}\n\
         flags: {{sources: [{{connection: fs, key: a.json}}]}}\nauth:\n  adminKeys: [{key}]\n"
    );
    let bootstrap = Bootstrap::from_yaml_with(&text, &Overrides::default()).unwrap();
    assert_eq!(bootstrap.auth.admin_keys.len(), 1);
    (format!("{bootstrap:?}"), key)
}

#[rstest]
#[case::display(printed(|key| format!("{key}")))]
#[case::debug(printed(|key| format!("{key:?}")))]
#[case::debug_in_a_list(printed(|key| format!("{:?}", vec![key])))]
#[case::a_parsed_bootstrap_file_does_not_print_its_admin_key(printed_in_a_bootstrap())]
fn fmt(#[case] row: (String, String)) {
    let (printed, key) = row;
    assert!(!printed.contains(&key), "{printed}");
}
