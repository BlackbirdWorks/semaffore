//! The depth limits of `yaml.v3` hold for every reader, and a long run of openers is left early: no reader may take the
//! quadratic time of a parser that scans all of it first.

use std::time::{Duration, Instant};

use semaffore_config::{Bootstrap, ConfigError, FlagSetDocument, Flags, SegmentsDocument, SetFile};

const TOO_DEEP: &str = "too deep";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reader {
    Flags,
    Segments,
    FlagSets,
    SetFile,
    Bootstrap,
}

const READERS: [Reader; 5] = [
    Reader::Flags,
    Reader::Segments,
    Reader::FlagSets,
    Reader::SetFile,
    Reader::Bootstrap,
];

impl Reader {
    fn read(self, text: &str) -> Result<(), ConfigError> {
        match self {
            Self::Flags => Flags::from_yaml(text).map(drop),
            Self::Segments => SegmentsDocument::from_yaml(text).map(drop),
            Self::FlagSets => FlagSetDocument::from_yaml(text).map(drop),
            Self::SetFile => SetFile::from_yaml(text).map(drop),
            Self::Bootstrap => Bootstrap::from_yaml(text).map(drop),
        }
    }

    /// A document of this reader with `value` under a key it does not know.
    fn with_unknown(self, value: &str) -> String {
        match self {
            Self::Flags => format!(
                "f:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n  zz: {value}\n"
            ),
            Self::FlagSets => format!("flagSets: []\nzz: {value}\n"),
            Self::Segments | Self::SetFile | Self::Bootstrap => format!("zz: {value}\n"),
        }
    }

    /// Whether the reader ignores an unknown key; the others refuse the file for the key itself.
    const fn is_lenient(self) -> bool {
        matches!(self, Self::Flags | Self::Segments | Self::FlagSets)
    }
}

/// `Segments` and `Flags` word the refusal as semaphore does for their files, the others name the reason.
fn refused_for_depth(reader: Reader, error: &ConfigError) -> bool {
    match reader {
        Reader::Segments => matches!(error, ConfigError::Read(_)),
        Reader::Flags | Reader::FlagSets | Reader::SetFile | Reader::Bootstrap => {
            error.to_string().contains(TOO_DEEP)
        }
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the unsafe code is in semaffore-yaml, which Miri tests; runs in normal CI"
)]
fn flow_nesting_is_bounded_at_ten_thousand_levels() {
    struct Case {
        levels: usize,
        within: bool,
    }
    let cases = [
        Case {
            levels: 300,
            within: true,
        },
        Case {
            levels: 9_999,
            within: true,
        },
        Case {
            levels: 10_001,
            within: false,
        },
    ];
    for case in cases {
        let value = format!("{}{}", "[".repeat(case.levels), "]".repeat(case.levels));
        for reader in READERS {
            let name = format!("{reader:?} at {} levels", case.levels);
            let read = reader.read(&reader.with_unknown(&value));
            if !case.within {
                let error = read.expect_err(&name);
                assert!(refused_for_depth(reader, &error), "{name}: {error}");
            } else if reader.is_lenient() {
                assert!(read.is_ok(), "{name}: {read:?}");
            } else {
                let error = read.expect_err(&name);
                assert!(!error.to_string().contains(TOO_DEEP), "{name}: {error}");
            }
        }
    }
}

#[test]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the unsafe code is in semaffore-yaml, which Miri tests; runs in normal CI"
)]
fn a_long_run_of_openers_is_refused_early() {
    struct Case {
        name: &'static str,
        before: &'static str,
        opener: &'static str,
    }
    let cases = [
        Case {
            name: "brackets",
            before: "f: ",
            opener: "[",
        },
        Case {
            name: "braces",
            before: "f: ",
            opener: "{a: ",
        },
        Case {
            name: "after an explicit key",
            before: "? a\n: b\nf: ",
            opener: "[",
        },
    ];
    for case in cases {
        let text = format!("{}{}", case.before, case.opener.repeat(160_000));
        for reader in READERS {
            let start = Instant::now();
            let read = reader.read(&text);
            let took = start.elapsed();
            assert!(read.is_err(), "{}, {reader:?}", case.name);
            assert!(
                took < Duration::from_secs(10),
                "{}, {reader:?}: {took:?}",
                case.name
            );
        }
    }
}

/// A difference from semaphore, which reads both: the time of the library's scanner grows with the events times the
/// open flow levels, so their product is bounded. The texts are a list at the root, which the scanner reads fast, and
/// no flag file: the one under the bound is refused for its shape.
#[test]
#[cfg_attr(
    miri,
    ignore = "over 2 minutes under Miri; the unsafe code is in semaffore-yaml, which Miri tests; runs in normal CI"
)]
fn a_text_both_deep_and_large_is_refused() {
    struct Case {
        name: &'static str,
        input: usize,
        want: bool,
    }
    let case = |name, input, want| Case { name, input, want };
    let cases = [
        case("900,000 items at 9,999 levels", 900_000, false),
        case("1,100,000 items at 9,999 levels", 1_100_000, true),
    ];
    for Case { name, input, want } in cases {
        let text = format!(
            "{}{}{}",
            "[".repeat(9_999),
            "0,".repeat(input),
            "]".repeat(9_999)
        );
        let error = Flags::from_yaml(&text).expect_err(name);
        assert_eq!(
            error.to_string().contains(TOO_DEEP),
            want,
            "{name}: {error}"
        );
    }
}
