//! Deep flow nesting and files without a document, read as the Go relay reads them.

use rstest::rstest;
use semaffore_config::{ConfigError, SetFile};

/// `yaml.v3` refuses flow nesting above 10,000 levels. The documents are closed, so only their depth can refuse them.
#[rstest]
#[case::lists("[", "]", "variations")]
#[case::mappings("{a: ", "}", "variations")]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the unsafe code is in semaffore-yaml, which Miri tests; runs in normal CI"
)]
fn deep_flow_nesting_is_refused(#[case] open: &str, #[case] close: &str, #[case] want: &str) {
    let input = format!("f: {}1{}", open.repeat(10_001), close.repeat(10_001));
    let got = semaffore_testhelpers::flags(&input);
    assert!(
        matches!(&got, Err(ConfigError::Invalid { path, .. }) if path == want),
        "{got:?}"
    );
}

/// Set files without a document are refused; a null document is a set file with nothing in it.
/// How the Go relay reads it: refused as a set file, refused as no YAML at all, or a set file with nothing in it.
enum Read {
    Refused,
    NotYaml,
    Empty,
}

#[rstest]
#[case::no_bytes("", Read::Refused)]
#[case::blank_lines("\n\n", Read::Refused)]
#[case::spaces("   ", Read::Refused)]
#[case::a_byte_order_mark("\u{feff}", Read::Refused)]
#[case::a_comment("# c\n", Read::Refused)]
#[case::comments_ended_by_cr("# c\r\r# d\r", Read::Refused)]
#[case::comments_ended_by_cr_lf("# c\r\n# d\r\n", Read::Refused)]
#[case::a_next_line_character("\u{85}", Read::Refused)]
#[case::a_line_separator("\u{2028}", Read::Refused)]
#[case::a_null_document("~\n", Read::Empty)]
// `yaml.v3` takes no tab where a node could start: a syntax error, not an empty file
#[case::a_tab("\t\n", Read::NotYaml)]
fn a_set_file_without_a_document_is_read_as_the_go_relay_reads_it(
    #[case] input: &str,
    #[case] want: Read,
) {
    let got = SetFile::from_yaml(input);
    match want {
        Read::Empty => assert!(
            matches!(&got, Ok(file) if *file == SetFile::default()),
            "{got:?}"
        ),
        Read::NotYaml => assert!(matches!(got, Err(ConfigError::Yaml(_))), "{got:?}"),
        Read::Refused => assert!(
            matches!(&got, Err(ConfigError::Invalid { path, .. }) if path == "flag set file"),
            "{got:?}"
        ),
    }
}

/// CR, NEL, LS and PS end a comment as LF does: what follows it is the document.
#[rstest]
#[case::cr("# c\rname: s\r")]
#[case::cr_lf("# c\r\nname: s\r\n")]
#[case::nel("# c\u{85}name: s\u{85}")]
#[case::ls("# c\u{2028}name: s")]
#[case::ps("# c\u{2029}name: s")]
fn a_set_file_behind_a_comment_is_read_with_every_line_break(#[case] input: &str) {
    let got = SetFile::from_yaml(input);
    assert!(
        matches!(&got, Ok(file) if file.name.as_deref() == Some("s")),
        "{got:?}"
    );
}

/// `yaml.v3` finds no token in a tab: it is not YAML, not an empty file.
#[test]
fn a_set_file_of_a_tab_is_not_yaml() {
    let got = SetFile::from_yaml("\t\n");
    assert!(matches!(got, Err(ConfigError::Yaml(_))), "{got:?}");
}

/// A flag file without a document has no flags, unless `yaml.v3` refuses a tab in it.
#[rstest]
#[case::a_tab("\t\n", false)]
#[case::a_tab_before_a_comment("\t# c\n", false)]
#[case::a_tab_inside_a_comment("# c\t\n", true)]
#[case::blank_lines("\n\n", true)]
fn a_flag_file_without_a_document_is_read_as_the_go_relay_reads_it(
    #[case] input: &str,
    #[case] want: bool,
) {
    let got = semaffore_testhelpers::flags(input);
    if want {
        assert!(matches!(&got, Ok(flags) if flags.0.is_empty()), "{got:?}");
    } else {
        assert!(matches!(got, Err(ConfigError::Yaml(_))), "{got:?}");
    }
}
