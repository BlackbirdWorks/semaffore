//! A YAML reading error shows the position and the key, never a value of the document (it may be a secret).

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
        Case {
            name: "a value with the words that precede what was expected",
            yaml: "version: 'x, expected marker-words'\n",
            value: "marker-words",
        },
        Case {
            name: "the same in a secret reference",
            yaml: "version: 2\nconnections:\n  v: {type: valkey, addresses: [\"h:6379\"], password: 'x, expected marker-words'}\n",
            value: "marker-words",
        },
        Case {
            name: "the same in a list of API keys",
            yaml: "version: 2\nflags: {apiKeys: 'x, expected marker-words'}\n",
            value: "marker-words",
        },
    ];
    for case in cases {
        let err = semaffore_testhelpers::bootstrap(case.yaml).unwrap_err();
        for text in [err.to_string(), format!("{err:?}")] {
            assert!(!text.contains(case.value), "{}: {text}", case.name);
            assert!(text.contains("line"), "{}: {text}", case.name);
        }
    }
}

#[test]
fn an_unknown_key_is_named() {
    let err = semaffore_testhelpers::bootstrap("version: 2\nstartTimout: 1\n").unwrap_err();
    assert!(err.to_string().contains("startTimout"), "{err}");
}
