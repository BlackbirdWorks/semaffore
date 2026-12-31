//! One table for each public method of the reader of a bootstrap file.

use rstest::rstest;
use semaffore_config::{Bootstrap, Checked, Overrides};

const GOOD: &str =
    "version: 2\nconnections: {c: {type: file, path: .}}\nflagSets: {sources: [{connection: c}]}\n";
/// A connection with a name the schema refuses, beside one that is not read.
const REFUSED: &str = "version: 2\nconnections:\n  a b: {type: file, path: .}\n  spare: 5\n  files: {type: file, path: .}\n";

fn checked(text: &str) -> Checked {
    Bootstrap::check_rules(text, &Overrides::default())
}

fn good() -> Bootstrap {
    Bootstrap::from_yaml_with(GOOD, &Overrides::default()).expect("a good file")
}

/// The words a start refusal has to hold, in the order given; none for a file that is read.
#[rstest]
#[case::a_good_file(GOOD, &[])]
#[case::no_document("", &["version: version 2 required"])]
#[case::another_version("version: 1\n", &["version"])]
#[case::a_refusal_of_the_start_tells_a_connection_name_that_does_not_print_by_its_place(
    "version: 2\nconnections:\n  \"a\u{202e}b\": {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: none, prefix: src/}\n",
    &["connections.<name on line 3 column 3>: "]
)]
// semaphore `validate` walks the names of a block sorted, so that is the order they are told in
#[case::refused_names_are_told_in_the_order_of_the_names(
    "version: 2\nconnections:\n  Zed: {type: file, path: .}\n  Abc: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: Zed, prefix: flagsets/}\n",
    &["<name on line 4 column 3>", "<name on line 3 column 3>"]
)]
fn from_yaml_with(#[case] text: &str, #[case] want: &[&str]) {
    let told = Bootstrap::from_yaml_with(text, &Overrides::default())
        .err()
        .map_or_else(String::new, |error| error.to_string());
    let places: Vec<Option<usize>> = want.iter().map(|words| told.find(words)).collect();
    assert_eq!(told.is_empty(), want.is_empty(), "{told}");
    assert!(
        places.iter().all(Option::is_some) && places.is_sorted(),
        "{told}"
    );
    assert!(!told.contains('\u{202e}'), "{told}");
}

/// Whether a part was read, and whether there is any fault and any broken rule.
#[rstest]
#[case::a_good_file(GOOD, (true, false, false))]
#[case::a_value_that_does_not_decode("version: 2\nflagSets:\n  maxObjects: x\n", (true, true, true))]
#[case::a_broken_rule_alone("version: 2\nconnections: {c: {type: file, path: .}}\nflagSets: {jitter: 7, sources: [{connection: c}]}\n", (true, false, true))]
#[case::no_mapping("[1]\n", (false, true, false))]
fn check_rules(#[case] text: &str, #[case] want: (bool, bool, bool)) {
    let got = checked(text);
    let seen = (
        got.part.is_some(),
        !got.faults.is_empty(),
        !got.rules.is_empty(),
    );
    assert_eq!(seen, want, "{:?} {:?}", got.faults, got.rules);
}

#[rstest]
#[case::a_declared_name("c", "c")]
#[case::a_name_the_schema_accepts("cache", "cache")]
#[case::a_name_the_schema_refuses("Not Declared", "<name not shown>")]
fn connection_name(#[case] name: &str, #[case] want: &str) {
    assert_eq!(good().connection_name(name).to_string(), want);
}

#[rstest]
#[case::a_name_the_schema_accepts("usage", "usage")]
#[case::a_name_the_schema_refuses("Not Declared", "<name not shown>")]
fn exporter_name(#[case] name: &str, #[case] want: &str) {
    assert_eq!(good().exporter_name(name).to_string(), want);
}

#[rstest]
#[case::those_the_schema_accepts(REFUSED, &["files", "spare"])]
#[case::a_good_file(GOOD, &["c"])]
#[case::no_connection("version: 2\n", &[])]
fn declared_names(#[case] text: &str, #[case] want: &[&str]) {
    let part = checked(text).part.expect("a mapping");
    let mut names: Vec<&str> = part.declared_names().collect();
    names.sort_unstable();
    assert_eq!(names, want);
}

/// The number of values that do not decode.
#[rstest]
#[case::a_file_that_decodes(GOOD, 0)]
#[case::two_values("version: 2\nflags: 1\nflagSets: 2\n", 2)]
#[case::one_value("version: 2\nflagSets: 2\n", 1)]
fn check_rules_tells_each_value_that_does_not_decode(#[case] text: &str, #[case] want: usize) {
    let faults = Bootstrap::check_rules(text, &Overrides::default()).faults;
    assert_eq!(faults.len(), want, "{faults:?}");
}

#[rstest]
#[case::a_path_that_is_written("version: 2\nflags:\n  x: 1\n", &["flags.x"], &[Some(3)])]
#[case::several("version: 2\nflags:\n  x: 1\n", &["version", "flags", "server"], &[Some(1), Some(2), None])]
#[case::no_path(GOOD, &[], &[])]
fn lines_of(#[case] text: &str, #[case] paths: &[&str], #[case] want: &[Option<usize>]) {
    assert_eq!(Bootstrap::lines_of(text, paths.iter().copied()), want);
}

#[rstest]
#[case::a_refused_name("a b", Some("<name on line 3 column 3>"))]
#[case::a_name_held_as_written("files", None)]
#[case::a_name_that_is_not_declared("other", None)]
fn folder_name(#[case] written: &str, #[case] want: Option<&str>) {
    assert_eq!(checked(REFUSED).folder_name(written), want);
}

#[rstest]
#[case::the_refused_names_alone(REFUSED, &[("a b", "<name on line 3 column 3>")])]
#[case::none(GOOD, &[])]
fn told_names(#[case] text: &str, #[case] want: &[(&str, &str)]) {
    let got = checked(text).told_names();
    let got: Vec<(&str, &str)> = got
        .iter()
        .map(|(written, told)| (written.as_str(), told.as_str()))
        .collect();
    assert_eq!(got, want);
}

/// `sources` of the second row holds an element that is not read, so the part is one element short.
#[rstest]
#[case::the_path_as_it_is(GOOD, "flagSets.sources[0]", "flagSets.sources[0]")]
#[case::after_an_element_that_is_not_read(
    "version: 2\nflagSets:\n  sources: [x, {connection: nowhere, prefix: a/}]\n",
    "flagSets.sources[0]",
    "flagSets.sources[1]"
)]
#[case::no_list("version: 2\n", "server.ops", "server.ops")]
fn written(#[case] text: &str, #[case] path: &str, #[case] want: &str) {
    assert_eq!(checked(text).written(path), want);
}
