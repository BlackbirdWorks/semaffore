//! The depth limits of `yaml.v3` hold for every reader, and a long run of openers is left early: no reader may take the
//! quadratic time of a parser that scans all of it first.

use rstest::rstest;
use semaffore_config::{ConfigError, FlagSetDocument};
use semaffore_testhelpers::set_file_from_yaml;

const TOO_DEEP: &str = "too deep";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reader {
    Flags,
    Segments,
    FlagSets,
    SetFile,
    Bootstrap,
}

impl Reader {
    fn read(self, text: &str) -> Result<(), ConfigError> {
        match self {
            Self::Flags => semaffore_testhelpers::flags(text).map(drop),
            Self::Segments => semaffore_testhelpers::segments_document(text).map(drop),
            Self::FlagSets => FlagSetDocument::from_yaml(text).map(drop),
            Self::SetFile => set_file_from_yaml(text).map(drop),
            Self::Bootstrap => semaffore_testhelpers::bootstrap(text).map(drop),
        }
    }

    /// A document of this reader with `value` under a key it does not know.
    fn with_unknown(self, value: &str) -> String {
        match self {
            Self::Flags => format!(
                "f:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n  zz: {value}\n"
            ),
            Self::FlagSets => format!("flagSets: []\nzz: {value}\n"),
            Self::Segments => semaffore_testhelpers::segments_file(&format!("zz: {value}\n")),
            Self::SetFile | Self::Bootstrap => format!("zz: {value}\n"),
        }
    }

    /// Whether the document is read by the typed YAML reader, whose nesting bound is 64 levels.
    const fn is_typed(self) -> bool {
        matches!(self, Self::Segments | Self::Bootstrap)
    }

    /// Whether the reader ignores an unknown key; the others refuse the file for the key itself.
    const fn is_lenient(self) -> bool {
        matches!(self, Self::Flags | Self::Segments | Self::FlagSets)
    }
}

/// `Segments` and `Flags` word the refusal as semaphore does for their files, the others name the reason.
fn refused_for_depth(reader: Reader, error: &ConfigError) -> bool {
    match reader {
        Reader::Segments => error.to_string().contains("nested too deeply"),
        Reader::Flags | Reader::FlagSets | Reader::SetFile | Reader::Bootstrap => {
            error.to_string().contains(TOO_DEEP)
        }
    }
}

#[rstest]
#[case::levels_300(300, true)]
#[case::levels_9999(9_999, true)]
#[case::levels_10001(10_001, false)]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the unsafe code is in semaffore-yaml, which Miri tests; runs in normal CI"
)]
fn flow_nesting_is_bounded_at_ten_thousand_levels(
    #[case] levels: usize,
    #[case] within: bool,
    #[values(
        Reader::Flags,
        Reader::Segments,
        Reader::FlagSets,
        Reader::SetFile,
        Reader::Bootstrap
    )]
    reader: Reader,
) {
    let value = format!("{}{}", "[".repeat(levels), "]".repeat(levels));
    let read = reader.read(&reader.with_unknown(&value));
    if !within || reader.is_typed() {
        let error = read.expect_err("too deep a document is refused");
        assert!(refused_for_depth(reader, &error), "{error}");
    } else if reader.is_lenient() {
        assert!(read.is_ok(), "{read:?}");
    } else {
        let error = read.expect_err("the unknown key is refused");
        assert!(!error.to_string().contains(TOO_DEEP), "{error}");
    }
}

#[rstest]
#[case::brackets("f: ", "[")]
#[case::braces("f: ", "{a: ")]
#[case::after_an_explicit_key("? a\n: b\nf: ", "[")]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the unsafe code is in semaffore-yaml, which Miri tests; runs in normal CI"
)]
fn a_long_run_of_openers_is_refused_early(
    #[case] before: &str,
    #[case] opener: &str,
    #[values(
        Reader::Flags,
        Reader::Segments,
        Reader::FlagSets,
        Reader::SetFile,
        Reader::Bootstrap
    )]
    reader: Reader,
) {
    let text = format!("{before}{}", opener.repeat(160_000));
    // the openers never close: a reader that went through all of them would refuse the end of the text, so
    // the depth as the reason shows that it left early
    let error = reader.read(&text).expect_err("openers are refused");
    assert!(refused_for_depth(reader, &error), "{error}");
}

/// With the fixed `simple_keys` scanner in `libyaml-rs`, inputs that are both deep and large are read without any work
/// cap, matching `yaml.v3`. The time it takes depends on the machine and is not asserted.
#[rstest]
#[case::root_list_1100000_items_at_9999_levels(false, false)]
#[case::flag_file_1100000_items_at_9999_levels_under_an_unknown_key(true, true)]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the unsafe code is in semaffore-yaml, which Miri tests; runs in normal CI"
)]
fn a_text_both_deep_and_large_is_judged_as_yaml_v3_judges_it(
    #[case] in_flag_file: bool,
    #[case] want_ok: bool,
) {
    let payload = format!(
        "{}{}{}",
        "[".repeat(9_999),
        "0,".repeat(1_100_000),
        "]".repeat(9_999)
    );
    let text = if in_flag_file {
        Reader::Flags.with_unknown(&payload)
    } else {
        payload
    };
    let read = semaffore_testhelpers::flags(&text);
    if want_ok {
        assert!(read.is_ok(), "{read:?}");
    } else {
        let error = read.expect_err("the list is no flag file");
        assert!(!error.to_string().contains(TOO_DEEP), "{error}");
    }
}

/// An implicit `key: value` pair inside a flow sequence pushes neither a flow level nor a block indent in `yaml.v3`,
/// so 9,999 nested pairs inside a flag file are accepted while 10,001 are refused for flow depth.
#[rstest]
#[case::nested_flow_pairs_9999(9_999, true)]
#[case::nested_flow_pairs_10001(10_001, false)]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the unsafe code is in semaffore-yaml, which Miri tests; runs in normal CI"
)]
fn implicit_pairs_in_flow_sequences_do_not_count_as_block_levels(
    #[case] levels: usize,
    #[case] want_ok: bool,
) {
    let payload = format!("{}0{}", "[k: ".repeat(levels), "]".repeat(levels));
    let text = Reader::Flags.with_unknown(&payload);
    let read = semaffore_testhelpers::flags(&text);
    if want_ok {
        assert!(read.is_ok(), "{read:?}");
    } else {
        let error = read.expect_err("too deep a document is refused");
        assert!(error.to_string().contains(TOO_DEEP), "{error}");
    }
}
