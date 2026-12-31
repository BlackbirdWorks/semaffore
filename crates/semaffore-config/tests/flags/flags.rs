//! One table for each public function that reads a flag file.

use rstest::rstest;
use semaffore_config::Flags;
use std::fmt::Write as _;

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

// each mapping merges the one before it twice, so the root expands to millions of visits
fn bomb() -> String {
    let mut bomb = "m0: &m0 {}\n".to_owned();
    for i in 1..=22_u8 {
        let before = i.saturating_sub(1);
        writeln!(bomb, "m{i}: &m{i} {{<<: [*m{before}, *m{before}]}}").unwrap();
    }
    bomb.push_str("<<: *m22\n");
    bomb
}

#[rstest]
#[case::keys_that_are_not_strings(
    "a: {}\n123: {}\ntrue: {}\n".to_owned(),
    &[("123", Some(2)), ("a", Some(1)), ("true", Some(3))]
)]
#[case::merges_past_the_alias_bound(bomb(), &[("m0", None)])]
#[case::each_flag("a:\n  disable: true\nb: {}\n".to_owned(), &[("a", Some(1)), ("b", Some(3))])]
#[case::no_yaml("a: [\n".to_owned(), &[("a", None)])]
fn lines_of_a_flag_and_no_part(#[case] text: String, #[case] want: &[(&str, Option<usize>)]) {
    let got = Flags::lines_of(&text, want.iter().map(|(flag, _)| (*flag, "")));
    let want: Vec<Option<usize>> = want.iter().map(|(_, line)| *line).collect();
    assert_eq!(got, want);
}

fn flag(extra: &str) -> String {
    format!("f:\n  variations: {{a: 1}}\n  defaultRule: {{variation: a}}\n{extra}")
}

fn owned(paths: &[&str]) -> Vec<String> {
    paths.iter().map(|path| (*path).to_owned()).collect()
}

#[rstest]
#[case::a_flag_a_default_rule_and_two_rules(
    semaffore_testhelpers::fixtures::UNKNOWN_FIELDS_FLAG.to_owned(),
    (
        5,
        owned(&[
            "f.<name on line 4 column 3>",
            "f.defaultRule.<name on line 3 column 31>",
            "f.targeting[0].<name on line 6 column 48>",
            "f.targeting[1].<name on line 7 column 56>",
            "f.targeting[1].<name on line 7 column 49>",
        ]),
    )
)]
#[case::no_unknown_key(flag(""), (0, Vec::new()))]
#[case::the_first_ten_in_the_order_of_the_names_not_of_the_file(
    flag(&(0..14).rev().fold(String::new(), |text, n| format!("{text}  x{n:02}: 1\n"))),
    (14, (0..10).map(|n| format!("f.<name on line {} column 3>", 17_usize.saturating_sub(n))).collect())
)]
#[case::a_long_path_is_cut_at_128_bytes(
    format!("{}: {{variations: {{a: 1}}, defaultRule: {{variation: a}}, z: 1}}\n", "n".repeat(200)),
    (1, vec!["n".repeat(128)])
)]
// semaphore tells both names; here an unknown key is told by its line
#[case::a_long_key_is_told_by_its_place(
    flag(&format!("  {}: 1\n", "n".repeat(200))),
    (1, vec!["f.<name on line 4 column 3>".to_owned()])
)]
#[case::a_long_path_is_cut_at_a_character_boundary_and_nothing_follows_it(
    format!("? {}\n: {{variations: {{a: 1}}, defaultRule: {{variation: a}}, z: 1}}\n", "\u{e9}".repeat(100)),
    (1, vec!["\u{e9}".repeat(64)])
)]
#[case::a_control_character_is_told_by_its_place(
    flag("  \"a\\tb\": 1\n"),
    (1, vec!["f.<name on line 4 column 3>".to_owned()])
)]
fn from_yaml_noting_flag_files_list_unknown_keys_in_the_order_of_semaphore(
    #[case] input: String,
    #[case] want: (usize, Vec<String>),
) {
    let (_, got) = Flags::from_yaml_noting(&input).unwrap();
    assert_eq!((got.count(), got.paths()), (want.0, want.1.as_slice()));
}

/// A flag with thirty targeting rules that do not read.
fn bad_steps() -> String {
    format!(
        "f:\n  targeting: [{}]\n",
        vec!["{disable: 7}"; 30].join(", ")
    )
}

const KEPT: usize = 10_000;

const IGNORED: &str = "extra: {x: 1, x: 2}";

/// A check keeps the lines of so many repeated keys and only counts the rest, so a repeat past them is counted and
/// not told by its line, whatever stands above it.
#[rstest]
#[case::every_repeat_is_counted(Flags::read_each(&format!("a:\n{}", "  disable: true\n".repeat(KEPT + 31))).1, "10010 more faults are not told")]
#[case::a_repeat_past_the_kept_ones_has_no_line(Flags::read_each(&format!(
                "a:\n  extra:\n{}c:\n{}",
                "    x: 1\n".repeat(KEPT + 1),
                "  disable: true\n".repeat(3),
            ))
            .1, "2 more faults are not told")]
#[cfg_attr(
    miri,
    ignore = "reads over ten thousand lines, too slow for Miri; natively checked"
)]
fn read_each_the_repeated_keys_past_the_kept_ones_are_only_counted(
    #[case] told: Vec<String>,
    #[case] last: &str,
) {
    assert_eq!(
        told.last().map(String::as_str),
        Some(last),
        "{} lines",
        told.len()
    );
}

/// A flag whose name has a dot is not taken for the ignored key that would be written the same.
#[rstest]
fn read_each_a_dotted_flag_name_is_not_an_ignored_key() {
    let text = format!(
        "a:\n  extra:\n{}a.extra:\n  disable: true\n  disable: true\n",
        "    x: 1\n".repeat(21)
    );
    let line = "a.extra.disable: the key is written twice at line 26";
    assert_eq!(Flags::read_each(&text).1, [line]);
}

/// A value refused below a merge key, or below a list of them, is named as the field of the mapping it is merged into.
#[rstest]
fn read_each_a_value_refused_below_a_merge_key_is_named_without_it() {
    let flags = "f: &f\n  variations: {a: 1}\n  defaultRule: [a]\ng:\n  <<: *f\nh:\n  <<: [*f]\n";
    let (_, _, lost) = Flags::read_each(flags);
    assert_eq!(lost, ["f.defaultRule", "g.defaultRule", "h.defaultRule"]);
}

/// A key written twice inside a value that no reader decodes refuses nothing, so it is no fault of the file.
#[rstest]
#[case::flags(Flags::read_each(&format!("f:\n  disable: 7\n  {IGNORED}\n")).1)]
fn read_each_a_repeated_key_inside_an_ignored_value_is_not_told(#[case] faults: Vec<String>) {
    assert_ne!(faults, Vec::<String>::new());
    assert!(
        faults.iter().all(|fault| !fault.contains("written twice")),
        "{faults:?}"
    );
}

/// Twenty lines and the count of the rest, for one entry and for a file. A repeat below a key that no reader has
/// refuses nothing: it takes no place of the twenty.
#[rstest]
#[case::faults_of_a_flag(Flags::read_each(&bad_steps()).1, "f: 10 more faults are not told")]
#[case::a_flag_file(
    Flags::read_each(&format!(
        "a:\n  extra:\n{}  defaultRule: {{variation: on1}}\nc:\n{}",
        "    x: 1\n".repeat(25),
        "  variations: {on1: true}\n".repeat(23)
    ))
    .1,
    "2 more faults are not told"
)]
fn read_each_read_faults_are_bounded_and_say_so(#[case] told: Vec<String>, #[case] last: &str) {
    assert_eq!(told.len(), 21, "{told:?}");
    assert_eq!(told.last().map(String::as_str), Some(last));
}
