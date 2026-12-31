//! `Flags::lines`: the line of each flag of a flag file.

use rstest::rstest;
use std::collections::BTreeMap;
use std::fmt::Write as _;

use semaffore_config::Flags;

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
    &[("123", 2), ("a", 1), ("true", 3)]
)]
#[case::merges_past_the_alias_bound(bomb(), &[])]
#[case::each_flag("a:\n  disable: true\nb: {}\n".to_owned(), &[("a", 1), ("b", 3)])]
#[case::no_yaml("a: [\n".to_owned(), &[])]
fn lines(#[case] text: String, #[case] want: &[(&str, usize)]) {
    let want: BTreeMap<String, usize> = want
        .iter()
        .map(|(key, line)| ((*key).to_owned(), *line))
        .collect();
    assert_eq!(Flags::lines(&text), want);
}
