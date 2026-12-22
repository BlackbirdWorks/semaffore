//! Deep flow nesting and files without a document, read as the Go relay reads them.

use semaffore_config::{Flags, SetFile};

/// `yaml.v3` refuses flow nesting above 10,000 levels.
#[test]
fn deep_flow_nesting_is_refused() {
    for opener in ["[", "{a: "] {
        let text = format!("f: {}", opener.repeat(10_001));
        assert!(Flags::from_yaml(&text).is_err(), "{opener}");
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
