//! A YAML reading error shows the position and the key, never a value of the document (it may be a secret).

use semaffore_config::Bootstrap;

#[test]
fn a_reading_error_holds_no_value_of_the_document() {
    struct Case {
        name: &'static str,
        yaml: &'static str,
        value: &'static str,
    }
    let cases = [
        Case {
            name: "a plain text where a secret reference goes",
            yaml: "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:6379\"], password: marker-plain-text}\n",
            value: "marker-plain-text",
        },
        Case {
            name: "a bad variant",
            yaml: "version: 2\nobservability: {logging: {level: marker-level}}\n",
            value: "marker-level",
        },
        Case {
            name: "a bad number",
            yaml: "version: marker-version\n",
            value: "marker-version",
        },
    ];
    for case in cases {
        let err = Bootstrap::from_yaml(case.yaml).unwrap_err();
        for text in [err.to_string(), format!("{err:?}")] {
            assert!(!text.contains(case.value), "{}: {text}", case.name);
            assert!(text.contains("line"), "{}: {text}", case.name);
        }
    }
}

#[test]
fn an_unknown_key_is_named() {
    let err = Bootstrap::from_yaml("version: 2\nzzUnknown: 1\n").unwrap_err();
    assert!(err.to_string().contains("zzUnknown"), "{err}");
}
