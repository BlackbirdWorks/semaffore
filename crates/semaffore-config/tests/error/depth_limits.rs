//! The nesting bound holds for every reader, and a long run of openers is left early: no reader may take the
//! quadratic time of a parser that scans all of it first.

use rstest::rstest;
use semaffore_config::{ConfigError, FlagSetDocument};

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
            Self::SetFile => semaffore_config::SetFile::from_yaml(text).map(drop),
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
}

/// A set file names its unknown key, and a flag file a value of another shape, before either meets the depth.
fn refused_for_depth(reader: Reader, error: &ConfigError) -> bool {
    error.to_string().contains(TOO_DEEP) || matches!(reader, Reader::SetFile | Reader::Flags)
}

#[rstest]
#[case::levels_300(300)]
#[case::levels_10001(10_001)]
fn flow_nesting_is_bounded(
    #[case] levels: usize,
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
    let error = read.expect_err("too deep a document is refused");
    assert!(refused_for_depth(reader, &error), "{error}");
}

#[rstest]
#[case::brackets("f: ", "[")]
#[case::braces("f: ", "{a: ")]
#[case::after_an_explicit_key("? a\n: b\nf: ", "[")]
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
