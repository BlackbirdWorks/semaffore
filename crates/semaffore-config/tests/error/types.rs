//! What a YAML reading error says of itself.

use rstest::rstest;
use semaffore_config::{ConfigError, SetFile, YamlError, YamlFault};

/// The error that the reader of a flag set file gives for `text`.
fn yaml_error(text: &str) -> Option<YamlError> {
    match SetFile::from_yaml_told(text, &std::collections::BTreeMap::default()) {
        Err(ConfigError::Yaml(yaml)) => Some(yaml),
        _ => None,
    }
}

#[rstest]
#[case::bad_syntax("flags: [a\n", YamlFault::Syntax)]
#[case::an_unknown_key("nope: 1\n", YamlFault::UnknownField)]
#[case::a_value_of_another_type("flags: 5\n", YamlFault::WrongType)]
fn fault(#[case] text: &str, #[case] want: YamlFault) {
    assert_eq!(yaml_error(text).map(|error| error.fault()), Some(want));
}

#[rstest]
#[case::the_first_line("nope: 1\n", Some(1))]
#[case::a_later_line("\n\nnope: 1\n", Some(3))]
fn location(#[case] text: &str, #[case] want: Option<usize>) {
    let line = yaml_error(text).map(|error| error.location().map(semaffore_config::Location::line));
    assert_eq!(line, Some(want));
}

#[rstest]
#[case::counted_from_one("nope: 1\n", 1)]
#[case::the_line_of_the_fault("flags: []\nnope: 1\n", 2)]
fn line(#[case] text: &str, #[case] want: usize) {
    let location = yaml_error(text).and_then(|error| error.location());
    assert_eq!(location.map(semaffore_config::Location::line), Some(want));
}
