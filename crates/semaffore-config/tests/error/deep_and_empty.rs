//! Deep flow nesting and files without a document, read as the Go relay reads them.

use rstest::rstest;
use semaffore_config::ConfigError;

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
