//! One table for each public function that reads a flag file.

use rstest::rstest;
use semaffore_config::Flags;

/// The number of flags and of unknown keys; none for a text that is refused.
#[rstest]
#[case::no_flag("{}", Some((0, 0)))]
#[case::a_flag("f: {variations: {a: 1}}", Some((1, 0)))]
#[case::an_unknown_key_is_no_error("f: {extra: 1}\ng: {}", Some((2, 1)))]
#[case::a_value_of_another_type("f: {targeting: 1}", None)]
#[case::no_yaml("f: [", None)]
fn from_yaml_noting(#[case] text: &str, #[case] want: Option<(usize, usize)>) {
    let got = Flags::from_yaml_noting(text).ok();
    assert_eq!(
        got.map(|(flags, unknown)| (flags.0.len(), unknown.count())),
        want
    );
}

const WITH_NULL: &str = "f:\n  targeting: [~, {variation: a}]\n";

#[rstest]
#[case::without_the_null_item_before_it(WITH_NULL, "f.targeting[1]", "f.targeting[0]")]
#[case::no_list_in_the_path(WITH_NULL, "f.disable", "f.disable")]
#[case::a_text_that_does_not_read("f: [", "f.targeting[1]", "f.targeting[1]")]
fn counted_places(#[case] text: &str, #[case] path: &str, #[case] want: &str) {
    assert_eq!(Flags::counted_places(text, vec![path.to_owned()]), [want]);
}

const RULES: &str = "a:\n  targeting:\n    - query: x\n    - query: y\n";

#[rstest]
#[case::the_line_of_the_rule(RULES, "a", "targeting[1]", Some(4))]
#[case::the_first_rule(RULES, "a", "targeting[0]", Some(3))]
#[case::a_part_the_file_does_not_write_is_of_the_flag(RULES, "a", "defaultRule", Some(1))]
#[case::a_text_that_does_not_read("a: [", "a", "targeting[0]", None)]
fn lines_of(
    #[case] text: &str,
    #[case] flag: &str,
    #[case] path: &str,
    #[case] want: Option<usize>,
) {
    let got = Flags::lines_of(text, [(flag, path)].into_iter());
    assert_eq!(got, [want]);
}

const NULL_FIRST: &str = "a:\n  targeting:\n    - null\n    - {query: x}\n";

#[rstest]
#[case::with_the_null_item_before_it(NULL_FIRST, "a", "targeting[0]", "targeting[1]")]
#[case::a_flag_that_is_not_written(NULL_FIRST, "b", "targeting[0]", "targeting[0]")]
#[case::a_text_that_does_not_read("a: [", "a", "targeting[0]", "targeting[0]")]
fn written_paths(#[case] text: &str, #[case] flag: &str, #[case] path: &str, #[case] want: &str) {
    assert_eq!(
        Flags::written_paths(text, [(flag, path)].into_iter()),
        [want]
    );
}

#[rstest]
#[case::beside_a_value_that_is_refused("a: {disable: [1], extra: 1}\n", 1)]
#[case::a_file_that_decodes("a: {extra: 1, other: 2}\n", 2)]
#[case::none("a: {}\n", 0)]
#[case::a_text_that_does_not_read("a: [", 0)]
fn unknown_of(#[case] text: &str, #[case] want: usize) {
    assert_eq!(Flags::unknown_of(text).count(), want);
}

/// The number of flags and of faults, and the paths that are lost.
#[rstest]
#[case::every_flag_reads("a: {}\nb: {}\n", (2, 0), &[])]
#[case::one_value_is_refused("a: {targeting: 1}\nb: {}\n", (2, 1), &["a.targeting"])]
#[case::a_text_that_does_not_read("a: [", (0, 1), &[])]
fn read_each(#[case] text: &str, #[case] want: (usize, usize), #[case] lost: &[&str]) {
    let (flags, faults, paths) = Flags::read_each(text);
    assert_eq!((flags.0.len(), faults.len()), want, "{faults:?}");
    assert_eq!(paths, lost);
}
