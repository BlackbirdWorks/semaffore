//! The hash slots of keys, as a cluster gives them.

#![cfg(test)]

use rstest::rstest;

#[rstest]
#[case::the_check_value_of_the_crc("123456789", 12_739)]
#[case::plain("foo", 12_182)]
#[case::the_tag_alone_counts("{foo}.following", 12_182)]
#[case::the_first_tag_counts("a{foo}{bar}", 12_182)]
#[case::empty("", 0)]
#[case::an_empty_tag_hashes_the_whole_key("{}foo", 9_500)]
fn slot_of(#[case] key: &str, #[case] want: u16) {
    assert_eq!(semaffore_valkey::slot_of(key), want);
}

/// An empty tag and an unclosed one hash the whole key.
#[rstest]
#[case::an_empty_tag("{}foo")]
#[case::an_unclosed_tag("{foo")]
fn slot_of_without_a_tag(#[case] key: &str) {
    assert_ne!(
        semaffore_valkey::slot_of(key),
        semaffore_valkey::slot_of("foo")
    );
}

/// The words of each command, and how many commands each group holds.
#[rstest]
#[case::nothing(&[], &[])]
#[case::one_slot(&["GET {a}1", "GET {a}2"], &[2])]
#[case::in_the_order_of_the_slots(&["GET foo", "GET bar", "GET foo"], &[1, 2])]
#[case::no_key_goes_first(&["GET foo", "PING", "PING"], &[2, 1])]
fn slot_groups(#[case] commands: &[&str], #[case] sizes: &[usize]) {
    let commands: Vec<Vec<String>> = commands
        .iter()
        .map(|line| line.split(' ').map(str::to_owned).collect())
        .collect();
    let got: Vec<usize> = semaffore_valkey::slot_groups(&commands)
        .iter()
        .map(Vec::len)
        .collect();
    assert_eq!(got, sizes);
}

#[rstest]
fn slot_groups_of_probe_commands() {
    let words = |parts: &[&str]| parts.iter().map(|p| (*p).to_owned()).collect::<Vec<_>>();
    // known slots: `foo` 12182, `bar` 5061; a hash tag decides the slot, so the two `{user1000}` keys share one
    assert_eq!(semaffore_valkey::slot_of("foo"), 12182);
    assert_eq!(semaffore_valkey::slot_of("bar"), 5061);
    assert_eq!(
        semaffore_valkey::slot_of("{user1000}.following"),
        semaffore_valkey::slot_of("{user1000}.followers")
    );
    let commands = vec![
        words(&["EXISTS", "foo"]),
        words(&["EXISTS", "{user1000}.following"]),
        words(&["SMISMEMBER", "bar", "init-probe"]),
        words(&["EXISTS", "{user1000}.followers"]),
    ];
    let groups = semaffore_valkey::slot_groups(&commands);
    let keys: Vec<Vec<&str>> = groups
        .iter()
        .map(|group| {
            group
                .iter()
                .filter_map(|words| words.get(1).map(String::as_str))
                .collect()
        })
        .collect();
    let slot_order = {
        let mut slots = vec![
            (semaffore_valkey::slot_of("foo"), vec!["foo"]),
            (semaffore_valkey::slot_of("bar"), vec!["bar"]),
            (
                semaffore_valkey::slot_of("{user1000}.following"),
                vec!["{user1000}.following", "{user1000}.followers"],
            ),
        ];
        slots.sort_by_key(|(slot, _)| *slot);
        slots.into_iter().map(|(_, keys)| keys).collect::<Vec<_>>()
    };
    assert_eq!(keys, slot_order);
}
