//! The API key never prints and compares by content.

use semaffore_config::{ApiKey, constant_time_eq};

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
