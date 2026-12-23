//! Deep flow nesting and files without a document, read as the Go relay reads them.

use semaffore_config::{ConfigError, SetFile};

/// `yaml.v3` refuses flow nesting above 10,000 levels. The documents are closed, so only their depth can refuse them.
#[test]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the unsafe code is in semaffore-yaml, which Miri tests; runs in normal CI"
)]
fn deep_flow_nesting_is_refused() {
    struct Case {
        name: &'static str,
        input: String,
        want: &'static str,
    }
    let nested =
        |open: &str, close: &str| format!("f: {}1{}", open.repeat(10_001), close.repeat(10_001));
    let cases = [
        Case {
            name: "lists",
            input: nested("[", "]"),
            want: "variations",
        },
        Case {
            name: "mappings",
            input: nested("{a: ", "}"),
            want: "variations",
        },
    ];
    for case in cases {
        let got = semaffore_testhelpers::flags(&case.input);
        assert!(
            matches!(&got, Err(ConfigError::Invalid { path, .. }) if path == case.want),
            "{}: {got:?}",
            case.name
        );
    }
}

/// Set files without a document are refused; a null document is a set file with nothing in it.
#[test]
fn a_set_file_without_a_document_is_read_as_the_go_relay_reads_it() {
    struct Case {
        name: &'static str,
        input: &'static str,
        want: Option<SetFile>,
    }
    let refused = |name, input| Case {
        name,
        input,
        want: None,
    };
    let cases = [
        refused("no bytes", ""),
        refused("blank lines", "\n\n"),
        refused("spaces", "   "),
        refused("a byte order mark", "\u{feff}"),
        refused("a comment", "# c\n"),
        refused("comments ended by CR", "# c\r\r# d\r"),
        refused("comments ended by CR LF", "# c\r\n# d\r\n"),
        refused("a next line character", "\u{85}"),
        refused("a line separator", "\u{2028}"),
        Case {
            name: "a null document",
            input: "~\n",
            want: Some(SetFile::default()),
        },
    ];
    // `yaml.v3` takes no tab where a node could start: a syntax error, not an empty file
    let tab = SetFile::from_yaml("\t\n");
    assert!(matches!(tab, Err(ConfigError::Yaml(_))), "a tab: {tab:?}");
    for case in cases {
        let got = SetFile::from_yaml(case.input);
        match case.want {
            Some(want) => assert!(
                matches!(&got, Ok(file) if *file == want),
                "{}: {got:?}",
                case.name
            ),
            None => assert!(
                matches!(&got, Err(ConfigError::Invalid { path, .. }) if path == "flag set file"),
                "{}: {got:?}",
                case.name
            ),
        }
    }
}

/// CR, NEL, LS and PS end a comment as LF does: what follows it is the document.
#[test]
fn a_set_file_behind_a_comment_is_read_with_every_line_break() {
    struct Case {
        name: &'static str,
        input: &'static str,
    }
    let cases = [
        Case {
            name: "CR",
            input: "# c\rname: s\r",
        },
        Case {
            name: "CR LF",
            input: "# c\r\nname: s\r\n",
        },
        Case {
            name: "NEL",
            input: "# c\u{85}name: s\u{85}",
        },
        Case {
            name: "LS",
            input: "# c\u{2028}name: s",
        },
        Case {
            name: "PS",
            input: "# c\u{2029}name: s",
        },
    ];
    for case in cases {
        let got = SetFile::from_yaml(case.input);
        assert!(
            matches!(&got, Ok(file) if file.name.as_deref() == Some("s")),
            "{}: {got:?}",
            case.name
        );
    }
}

/// `yaml.v3` finds no token in a tab: it is not YAML, not an empty file.
#[test]
fn a_set_file_of_a_tab_is_not_yaml() {
    let got = SetFile::from_yaml("\t\n");
    assert!(matches!(got, Err(ConfigError::Yaml(_))), "{got:?}");
}

/// A flag file without a document has no flags, unless `yaml.v3` refuses a tab in it.
#[test]
fn a_flag_file_without_a_document_is_read_as_the_go_relay_reads_it() {
    struct Case {
        name: &'static str,
        input: &'static str,
        want: bool,
    }
    let cases = [
        Case {
            name: "a tab",
            input: "\t\n",
            want: false,
        },
        Case {
            name: "a tab before a comment",
            input: "\t# c\n",
            want: false,
        },
        Case {
            name: "a tab inside a comment",
            input: "# c\t\n",
            want: true,
        },
        Case {
            name: "blank lines",
            input: "\n\n",
            want: true,
        },
    ];
    for case in cases {
        let got = semaffore_testhelpers::flags(case.input);
        if case.want {
            assert!(
                matches!(&got, Ok(flags) if flags.0.is_empty()),
                "{}: {got:?}",
                case.name
            );
        } else {
            assert!(
                matches!(got, Err(ConfigError::Yaml(_))),
                "{}: {got:?}",
                case.name
            );
        }
    }
}
