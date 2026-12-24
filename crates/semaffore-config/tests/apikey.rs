//! The API key never prints and compares by content.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use semaffore_config::{ApiKey, Bootstrap, Overrides, constant_time_eq};

/// The admin key of the bootstrap row, base64.
const ADMIN_KEY: &str = "cGxhaW4tYWRtaW4=";

#[test]
fn comparison_rows() {
    let rows = [
        ("same", "same", true),
        ("same", "sane", false),
        ("short", "shorter", false),
        ("", "", true),
        ("", "x", false),
    ];
    for (configured, presented, want) in rows {
        assert_eq!(
            constant_time_eq(configured, presented),
            want,
            "{configured}"
        );
        assert_eq!(
            ApiKey::from(configured.to_owned()) == ApiKey::from(presented.to_owned()),
            want
        );
    }
}

#[test]
fn key_does_not_print() {
    let key = ApiKey::from("not-a-real-value".to_owned());
    for text in [
        format!("{key}"),
        format!("{key:?}"),
        format!("{:?}", vec![key]),
    ] {
        assert!(!text.contains("not-a-real"), "{text}");
    }
}

#[test]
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
