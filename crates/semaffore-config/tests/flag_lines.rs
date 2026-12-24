//! `Flags::lines`: the line of each flag of a flag file.

#![cfg(test)]

use std::collections::BTreeMap;
use std::fmt::Write as _;

use semaffore_config::Flags;

#[test]
fn lines_are_told_for_every_key_the_reader_takes() {
    struct Case {
        name: &'static str,
        text: String,
        want: BTreeMap<String, usize>,
    }
    // each mapping merges the one before it twice, so the root expands to millions of visits
    let mut bomb = "m0: &m0 {}\n".to_owned();
    for i in 1..=22 {
        writeln!(bomb, "m{i}: &m{i} {{<<: [*m{}, *m{}]}}", i - 1, i - 1).unwrap();
    }
    bomb.push_str("<<: *m22\n");
    let want = |lines: &[(&str, usize)]| {
        lines
            .iter()
            .map(|(key, line)| ((*key).to_owned(), *line))
            .collect()
    };
    let cases = [
        Case {
            name: "keys that are not strings",
            text: "a: {}\n123: {}\ntrue: {}\n".to_owned(),
            want: want(&[("123", 2), ("a", 1), ("true", 3)]),
        },
        Case {
            name: "merges past the alias bound",
            text: bomb,
            want: BTreeMap::new(),
        },
    ];
    for case in cases {
        assert_eq!(Flags::lines(&case.text), case.want, "{}", case.name);
    }
}
