//! A key name that looks like a secret is told by its place and length, in the start refusal, the ignored keys and the
//! findings of a check.

#![cfg(test)]

use base64::{Engine, engine::general_purpose::STANDARD};
use proptest::prelude::*;
use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides, Place, Told, looks_like_secret, schema, valid_name};

// Secret-looking names are kept encoded.
const UUID: &str = "M2Y5YTFjN2UtNWI0ZC00ZThhLTljMmYtN2QxZTZiOGE0YzNm";
const HEX32: &str = "OWY4NmQwODE4ODRjN2Q2NTlhMmZlYWEwYzU1YWQwMTU=";
const BASE64: &str = "a1E3Ky96UHgyTGQ5VncvUm00WWM9PQ==";
const USER_AT_HOST: &str = "c3ZjdXNlcjpodW50ZXIyem9uZUBjYWNoZS5pbnRlcm5hbA==";
const SPACED: &str = "Q29ycmVjdEhvcnNlIEJhdHRlcnlTdGFwbGU=";
const LONG: &str = "cVJzVHVWd1h5WmFCY0RlRmdIaUprTG1Ob1BxUnNUdVZ3WHlaYUI=";
const DIGITS: &str = "OTA4MTcyNjM1NDQ1";
const DOTTED: &str = "a1E3enB4Mi5sZDl2d3I=";

fn decoded(encoded: &str) -> String {
    String::from_utf8(STANDARD.decode(encoded).expect("base64")).expect("text")
}

#[rstest]
#[case::a_plain_typo("timeoutt")]
#[case::another_spelling("apiKey")]
#[case::snake_case("api_keys")]
#[case::a_known_key("responseChecksumValidation")]
#[case::a_key_of_another_relay("readFrom")]
#[case::a_header_name("x-honeycomb-team")]
#[case::the_empty_name("")]
#[case::the_merge_key("<<")]
#[case::a_short_number("1")]
fn a_plain_name_is_told(#[case] name: &str) {
    assert!(!looks_like_secret(name), "{name}");
    assert_eq!(Told::header(name, Place::At(1)).to_string(), name);
}

#[rstest]
#[case::a_uuid(UUID)]
#[case::a_hex_string(HEX32)]
#[case::base64_with_marks(BASE64)]
#[case::a_user_and_a_host(USER_AT_HOST)]
#[case::a_name_with_a_space(SPACED)]
#[case::a_long_name(LONG)]
#[case::a_number(DIGITS)]
#[case::a_dotted_name(DOTTED)]
fn a_secret_looking_name_is_not_told(#[case] encoded: &str) {
    let name = decoded(encoded);
    assert!(looks_like_secret(&name));
    assert_eq!(
        Told::header(&name, Place::At(2)).to_string(),
        format!("header 2 ({} characters)", name.chars().count())
    );
}

fn known_keys(node: &'static schema::Node, into: &mut Vec<&'static str>) {
    match node {
        schema::Node::Struct { fields, .. } => {
            for (name, below) in *fields {
                into.push(name);
                known_keys(below, into);
            }
        }
        schema::Node::Map(below) | schema::Node::List(below) => known_keys(below, into),
        schema::Node::Value => {}
    }
}

#[test]
fn every_key_the_relay_knows_is_told() {
    let mut keys = Vec::new();
    for root in [
        schema::BOOTSTRAP,
        schema::SET_FILE,
        schema::FLAG_SET_DOCUMENT,
        schema::FLAG_FILE,
        schema::SEGMENTS_FILE,
    ] {
        known_keys(root, &mut keys);
    }
    keys.retain(|key| looks_like_secret(key));
    assert_eq!(keys, Vec::<&str>::new());
}

/// A key that is taken out for being written twice keeps its place, and the keys after it keep theirs.
#[test]
fn places_are_those_of_the_file_when_a_key_is_written_twice() {
    let (first, after) = (decoded(SPACED), decoded(USER_AT_HOST));
    let yaml = format!(
        "version: 2\nflags: {{sources: [], \"{first}\": 1, \"{first}\": 2, \"{after}\": 3}}\n"
    );
    let checked = Bootstrap::check_rules(&yaml, &Overrides::default());
    let told = format!("{:?} {:?}", checked.faults, checked.rules);
    for (place, name) in [(3, &first), (4, &after)] {
        let want = format!("key {place} of the block ({} characters)", name.len());
        assert!(told.contains(&want), "{want} in {told}");
    }
}

/// What is not read is listed under the name as it is told, which the rules are built with too.
#[test]
fn what_is_not_read_is_listed_under_the_name_as_told() {
    let name = decoded(SPACED);
    let yaml = format!(
        "version: 2\nconnections:\n  \"{name}\": {{type: valkey, sentinel: {{addresses: ['h:1']}}, database: x}}\n"
    );
    let checked = Bootstrap::check_rules(&yaml, &Overrides::default());
    let told_name = Told::written(&name, Place::At(1));
    let lost = [
        format!("connections.{told_name}.database"),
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
    fn no_piece_of_a_secret_shaped_name_is_told(
        name in "([a-zA-Z0-9]{8}[=@ :/+][a-zA-Z0-9]{8,30})|([0-9a-f]{32,40})",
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
