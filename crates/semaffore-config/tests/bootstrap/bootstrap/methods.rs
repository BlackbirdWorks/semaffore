//! One table for each public method of the reader of a bootstrap file.

use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides};

const GOOD: &str =
    "version: 2\nconnections: {c: {type: file, path: .}}\nflagSets: {sources: [{connection: c}]}\n";
/// A connection with a name the schema refuses, beside one that is not read.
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
