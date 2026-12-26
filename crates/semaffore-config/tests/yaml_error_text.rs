//! A YAML reading error shows the position and the key, never a value of the document (it may be a secret).

use semaffore_config::{Bootstrap, Overrides};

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
    let err = semaffore_testhelpers::bootstrap("version: 2\nzzUnknown: 1\n").unwrap_err();
    assert!(err.to_string().contains("zzUnknown"), "{err}");
}

/// Below a free-form block neither the start nor a check names a key of the owner's data, and both keep the reason.
/// Where no such key stands on the way, the path is told whole.
#[test]
fn a_bad_value_in_a_free_form_block_keeps_its_reason() {
    struct Case {
        name: &'static str,
        text: &'static str,
        start: &'static str,
        check: &'static [&'static str],
    }
    let cases = [
        Case {
            name: "context enrichment",
            text: "version: 2\nevaluation: {contextEnrichment: {team: {ids: [a, ~]}}}\n",
            start: "yaml: evaluation.contextEnrichment.team: empty list entry at line 2 column 50",
            check: &[
                "yaml: evaluation.contextEnrichment.team: empty list entry at line 2 column 50",
            ],
        },
        Case {
            name: "client block",
            text: "version: 2\nconnections: {control: {type: s3, bucket: b, client: {team: {ids: [a, ~]}}}}\n",
            start: "yaml: connections.control.client: empty list entry at line 2 column 71",
            check: &[
                "yaml: connections.control.client: empty list entry at line 2 column 71",
                "yaml: connections.control: missing field `region` at line 2 column 24",
            ],
        },
        Case {
            name: "a list directly under context enrichment",
            text: "version: 2\nevaluation: {contextEnrichment: {ids: [a, ~]}}\n",
            start: "yaml: evaluation.contextEnrichment.ids[1]: empty list entry at line 2 column 43",
            check: &[
                "yaml: evaluation.contextEnrichment.ids[1]: empty list entry at line 2 column 43",
            ],
        },
    ];
    for case in cases {
        let start = Bootstrap::from_yaml_with(case.text, &Overrides::default())
            .map(|_| ())
            .map_err(|error| error.to_string());
        assert_eq!(start, Err(case.start.to_owned()), "{}", case.name);
        let checked = Bootstrap::check_rules(case.text, &Overrides::default());
        assert_eq!(checked.faults, case.check, "{}", case.name);
    }
}
