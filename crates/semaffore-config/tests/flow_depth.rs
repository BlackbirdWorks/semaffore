//! Deep flow nesting is refused before a parser runs (the parsers take quadratic time on it), and a bracket that opens
//! no flow collection is not counted: the Go relay serves each of the accepted files.

use std::time::{Duration, Instant};

use semaffore_config::{Bootstrap, FlagSetDocument, Flags, SegmentsDocument, SetFile};

#[test]
fn every_reader_refuses_deep_unclosed_nesting_fast() {
    type Refuses = fn(&str) -> bool;
    let readers: [(&str, Refuses); 5] = [
        ("flag file", |text| Flags::from_yaml(text).is_err()),
        ("set file", |text| SetFile::from_yaml(text).is_err()),
        ("flag set document", |text| {
            FlagSetDocument::from_yaml(text).is_err()
        }),
        ("segments file", |text| {
            SegmentsDocument::from_yaml(text).is_err()
        }),
        ("bootstrap file", |text| Bootstrap::from_yaml(text).is_err()),
    ];
    for opener in ["[", "{a: "] {
        let text = format!("f: {}", opener.repeat(160_000));
        for (name, refuses) in readers {
            let began = Instant::now();
            assert!(refuses(&text), "{name} {opener}");
            // far above the linear scan, far below the minute the parsers take
            assert!(began.elapsed() < Duration::from_secs(10), "{name} {opener}");
        }
    }
}

#[test]
fn a_bracket_that_opens_no_collection_is_not_counted() {
    let many = "[".repeat(20_000);
    let tail = "  defaultRule: {variation: a}\n";
    let cases = [
        (
            "quoted",
            format!("f:\n  variations: {{a: \"{many}\"}}\n{tail}"),
        ),
        (
            "block scalar",
            format!("f:\n  variations:\n    a: |\n      {many}\n{tail}"),
        ),
        (
            "comment",
            format!("# {many}\nf:\n  variations: {{a: 1}}\n{tail}"),
        ),
        (
            "plain scalar over two lines",
            format!("f:\n  variations:\n    a: x {many}\n      {many}\n{tail}"),
        ),
    ];
    for (name, text) in cases {
        assert!(Flags::from_yaml(&text).is_ok(), "{name}");
    }
}

/// Set files and flag files without a document, as the Go relay read them.
#[test]
fn a_file_without_a_document_is_read_as_the_go_relay_reads_it() {
    for text in ["", "\n\n", "   ", "\u{feff}", "# c\n", "\t\n"] {
        assert!(SetFile::from_yaml(text).is_err(), "set file {text:?}");
    }
    assert_eq!(SetFile::from_yaml("~\n").ok(), Some(SetFile::default()));
    for (text, read) in [
        ("\t\n", false),
        ("\t# c\n", false),
        ("# c\t\n", true),
        ("\n\n", true),
    ] {
        assert_eq!(Flags::from_yaml(text).is_ok(), read, "flag file {text:?}");
    }
}
