//! The hash slots of keys, as a cluster gives them.

#![cfg(test)]

use rstest::rstest;
use semaffore_valkey as valkey;

#[rstest]
#[case::the_check_value_of_the_crc("123456789", 12_739)]
#[case::plain("foo", 12_182)]
#[case::the_tag_alone_counts("{foo}.following", 12_182)]
#[case::the_first_tag_counts("a{foo}{bar}", 12_182)]
#[case::empty("", 0)]
fn slot_of(#[case] key: &str, #[case] want: u16) {
    assert_eq!(valkey::slot_of(key), want);
}

/// An empty tag and an unclosed one hash the whole key.
#[rstest]
#[case::an_empty_tag("{}foo")]
#[case::an_unclosed_tag("{foo")]
fn slot_of_without_a_tag(#[case] key: &str) {
    assert_ne!(valkey::slot_of(key), valkey::slot_of("foo"));
}

/// The words of each command, and how many commands each group holds.
#[rstest]
#[case::nothing(&[], &[])]
#[case::one_slot(&["GET {a}1", "GET {a}2"], &[2])]
#[case::in_the_order_of_the_slots(&["GET foo", "GET bar", "GET foo"], &[1, 2])]
#[case::no_key_goes_first(&["GET foo", "PING"], &[1, 1])]
fn slot_groups(#[case] commands: &[&str], #[case] sizes: &[usize]) {
    let commands: Vec<Vec<String>> = commands
        .iter()
        .map(|line| line.split(' ').map(str::to_owned).collect())
        .collect();
    let got: Vec<usize> = valkey::slot_groups(&commands)
        .iter()
        .map(Vec::len)
        .collect();
    assert_eq!(got, sizes);
}
