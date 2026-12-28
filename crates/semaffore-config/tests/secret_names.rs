//! A key or a name that is unknown or refused is told by where it stands, never by what it is, in the start refusal,
//! the ignored keys and the findings of a check.

#![cfg(test)]

use base64::{Engine, engine::general_purpose::STANDARD};
use proptest::prelude::*;
use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides, Place, Told, valid_name};

// Secret-looking names are kept encoded.
const USER_AT_HOST: &str = "c3ZjdXNlcjpodW50ZXIyem9uZUBjYWNoZS5pbnRlcm5hbA==";
const SPACED: &str = "Q29ycmVjdEhvcnNlIEJhdHRlcnlTdGFwbGU=";

fn decoded(encoded: &str) -> String {
    String::from_utf8(STANDARD.decode(encoded).expect("base64")).expect("text")
}

#[rstest]
#[case::a_mark(Told::at(Place::At(14, 5)), "<name on line 14 column 5>")]
#[case::no_mark(Told::at(Place::Unknown), "<name not shown>")]
#[case::a_refused_name(Told::chosen("a b", Place::At(3, 3)), "<name on line 3 column 3>")]
#[case::an_accepted_name(Told::chosen("cache", Place::At(3, 3)), "cache")]
fn there_is_one_wording(#[case] told: Told<'_>, #[case] want: &str) {
    assert_eq!(told.to_string(), want);
    assert_eq!(format!("{told:?}"), want);
}

/// A key that is written twice is told by the line of the second one, and the keys after it by theirs.
#[test]
fn places_are_those_of_the_file_when_a_key_is_written_twice() {
    let (first, after) = (decoded(SPACED), decoded(USER_AT_HOST));
    let yaml = format!(
        "version: 2\nflags:\n  sources: []\n  \"{first}\": 1\n  \"{first}\": 2\n  \"{after}\": 3\n"
    );
    let checked = Bootstrap::check_rules(&yaml, &Overrides::default());
    let told = format!("{:?} {:?}", checked.faults, checked.rules);
    for line in [4, 5, 6] {
        let want = format!("<name on line {line} column 3>");
        assert!(told.contains(&want), "{want} in {told}");
    }
    assert!(!told.contains(&first) && !told.contains(&after), "{told}");
}

/// What is not read is listed under the name as it is told, which the rules are built with too.
#[test]
fn what_is_not_read_is_listed_under_the_name_as_told() {
    let name = decoded(SPACED);
    let yaml = format!(
        "version: 2\nconnections:\n  \"{name}\": {{type: valkey, sentinel: {{addresses: ['h:1']}}, database: x}}\n"
    );
    let checked = Bootstrap::check_rules(&yaml, &Overrides::default());
    let told_name = Told::at(Place::At(3, 3));
    let lost = [
        format!("connections.{told_name}.<name on line 3 column 80>"),
        format!("connections.{told_name}.masterName"),
    ];
    for path in &lost {
        assert!(checked.lost.contains(path), "{path} in {:?}", checked.lost);
    }
    let part = checked.part.expect("a mapping");
    assert!(part.connections.contains_key(&told_name.to_string()));
    let held = format!("{part:?}");
    assert!(!held.contains(&name), "{held}");
    let told = format!("{:?} {:?}", checked.faults, checked.rules);
    assert!(!told.contains(&name), "{told}");
    assert!(!format!("{:?}", checked.lost).contains(&name));
}

proptest! {
    #[test]
    fn no_piece_of_an_unknown_or_refused_name_is_told(
        name in "([a-zA-Z0-9]{8}[=@ :/+][a-zA-Z0-9]{8,30})|([0-9a-f]{32,40})|(q[qxzj]{8,16})",
        place in 0_usize..3,
    ) {
        let yaml = match place {
            0 => format!("version: 2\nflags:\n  \"{name}\": x\n"),
            1 => format!("version: 2\nconnections:\n  v: {{type: valkey, addresses: ['h:1'], client: {{\"{name}\": x}}}}\n"),
            _ => format!("version: 2\nconnections:\n  \"{name}\": {{type: file, path: .}}\n"),
        };
        // a connection name the schema accepts is told whole
        prop_assume!(place != 2 || !valid_name(&name));
        let checked = Bootstrap::check_rules(&yaml, &Overrides::default());
        let started = Bootstrap::from_yaml_with(&yaml, &Overrides::default())
            .map_or_else(|error| format!("{error} {error:?}"), |read| format!("{read:?}"));
        let told = format!("{started} {:?} {:?}", checked.faults, checked.rules);
        let characters: Vec<char> = name.chars().collect();
        for piece in characters.windows(6) {
            let piece: String = piece.iter().collect();
            prop_assert!(!told.contains(&piece), "{} in {}", piece, told);
        }
    }
}
