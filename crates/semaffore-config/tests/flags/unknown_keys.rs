//! One table for each public method of the count of unknown keys.

use rstest::rstest;
use semaffore_config::{Flags, UnknownKeys};

/// A flag file whose one flag has `count` keys that no field knows.
fn unknown(count: usize) -> UnknownKeys {
    let keys: Vec<String> = (10..).take(count).map(|at| format!("x{at}: 1")).collect();
    Flags::unknown_of(&format!("f: {{{}}}\n", keys.join(", ")))
}

#[rstest]
#[case::none(0, 0)]
#[case::one(1, 1)]
#[case::those_without_a_kept_path_too(25, 25)]
fn count(#[case] keys: usize, #[case] want: usize) {
    assert_eq!(unknown(keys).count(), want);
}

#[rstest]
#[case::none(0, 0)]
#[case::each_of_a_few(3, 3)]
#[case::the_first_ten(25, 10)]
fn paths(#[case] keys: usize, #[case] want: usize) {
    let unknown = unknown(keys);
    assert_eq!(unknown.paths().len(), want);
    assert!(unknown.paths().iter().all(|path| path.starts_with("f.")));
}

#[rstest]
#[case::none(0, 0)]
#[case::each_of_a_few(3, 3)]
#[case::the_first_twenty(25, 20)]
fn checked_paths(#[case] keys: usize, #[case] want: usize) {
    let unknown = unknown(keys);
    assert_eq!(unknown.checked_paths().len(), want);
    assert!(unknown.checked_paths().starts_with(unknown.paths()));
}
