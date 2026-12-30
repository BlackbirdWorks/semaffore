//! A key or a name that is unknown or refused is told by where it stands, never by what it is, in the start refusal,
//! the ignored keys and the findings of a check.

#![cfg(test)]

use base64::{Engine, engine::general_purpose::STANDARD};
use proptest::prelude::{prop_assert, prop_assume, proptest};
use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides, Place, SetFile, SoundEntry, Told, valid_name};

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
        // a connection name the schema accepts is told whole
        prop_assume!(place != 2 || !valid_name(&name));
        let told_of = |name: &str| {
            let yaml = match place {
                0 => format!("version: 2\nflags:\n  \"{name}\": x\n"),
                1 => format!("version: 2\nconnections:\n  v: {{type: valkey, addresses: ['h:1'], client: {{\"{name}\": x}}}}\n"),
                _ => format!("version: 2\nconnections:\n  \"{name}\": {{type: file, path: .}}\n"),
            };
            let checked = Bootstrap::check_rules(&yaml, &Overrides::default());
            let started = Bootstrap::from_yaml_with(&yaml, &Overrides::default())
                .map_or_else(|error| format!("{error} {error:?}"), |read| format!("{read:?}"));
            format!("{started} {:?} {:?}", checked.faults, checked.rules)
        };
        let told = told_of(&name);
        // what is told of any name, such as the word `column`, is the wording and not the name
        let wording = told_of("~ ~");
        let characters: Vec<char> = name.chars().collect();
        for piece in characters.windows(6) {
            let piece: String = piece.iter().collect();
            prop_assert!(!told.contains(&piece) || wording.contains(&piece), "{} in {}", piece, told);
        }
    }
}

const S3: &str =
    "version: 2\nconnections:\n  s:\n    type: s3\n    bucket: b\n    region: eu-west-1\n";

/// The reading does not say where the key of a mapping read by its `type` stands, so it is looked for by its name: a
/// line is given only when one key of the connection has that name, and never that of another key of it.
#[rstest]
#[case::valid_one_level_up(
    "    credentials:\n      type: static\n      region: eu-west-1\n",
    None
)]
#[case::unknown_at_two_depths("    zone: 1\n    credentials: {type: static, zone: 2}\n", None)]
#[case::one_key_of_the_name(
    "    credentials:\n      type: static\n      zone: 1\n",
    Some((9, 7))
)]
fn an_unknown_key_without_a_mark_has_a_line_only_when_it_is_certain(
    #[case] below: &str,
    #[case] place: Option<(usize, usize)>,
) {
    let refused = Bootstrap::from_yaml_with(&format!("{S3}{below}"), &Overrides::default())
        .expect_err("an unknown key")
        .to_string();
    let told = Told::at(Place::from(place)).to_string();
    let at = place.map(|(line, column)| format!(" at line {line} column {column}"));
    assert!(
        refused.starts_with(&format!("yaml: connections.s: unknown field `{told}`")),
        "{refused}"
    );
    match at {
        Some(at) => assert!(refused.ends_with(&at), "{refused}"),
        None => assert!(!refused.contains("line "), "{refused}"),
    }
}

/// An element that was taken out of a list moves the ones after it up: each is still told by its own line.
#[test]
fn a_set_file_entry_after_one_taken_out_is_told_by_its_own_line() {
    let name = decoded(SPACED);
    let text = format!(
        "name: a\nflags:\n  - {{key: a.yaml, connection: \"{name}\"}}\n  - [1]\n  - {{key: b.yaml, connection: \"{name}\"}}\n"
    );
    let set = SetFile::partial(&text).expect("a mapping");
    let told: Vec<_> = set.flags.into_iter().map(|one| one.connection).collect();
    let want = [3, 5].map(|line| Some(Told::at(Place::At(line, 31)).to_string()));
    assert_eq!(told, want);
}

/// The bound on text that aliases repeat holds over the whole file, past the entries that are read field by field.
#[test]
fn faulty_entries_do_not_restart_the_bound_on_aliased_text() {
    let entry = format!("&e {{key: \"{}\"}}", "k".repeat(900));
    let text = format!("flags: [{entry}{}]\n", ", {key: [1]}, *e".repeat(10));
    let [flags, _] = SetFile::sound_entries_within(&text, 4_000);
    let long = |one: &&SoundEntry| one.entry.key.as_ref().is_some_and(|key| key.len() > 1);
    let kept = flags.iter().filter(long).count();
    // the written entry and, of the 10 aliases, those that fit into the bound
    assert!((2..=5).contains(&kept), "{kept}");
}

/// A repeated key of a `client` block keeps its first value, and so the place of the first.
#[test]
fn a_repeated_client_key_is_told_by_the_place_of_the_one_kept() {
    let text = "version: 2\nconnections:\n  v:\n    type: valkey\n    addresses: ['h:1']\n    client:\n      typo: 1\n      typo: 2\n";
    let part = Bootstrap::check_rules(text, &Overrides::default())
        .part
        .expect("a mapping");
    let told = format!("{:?}", part.ignored);
    let want = format!("[Client {{ name: v, key: {} }}]", Told::at(Place::At(7, 7)));
    assert_eq!(told, want);
}

/// A document refused for its aliases is not read for names, also when the refusal comes from inside a list.
#[test]
fn no_name_is_read_of_a_document_refused_for_its_aliases() {
    // each list names the one before it ten times: a few hundred bytes that stand for over a hundred thousand nodes
    let ten = |name: char| vec![format!("*{name}"); 10].join(", ");
    let text = format!(
        "version: 2\nconnections:\n  \"{}\": {{type: file, path: .}}\nflags:\n  sources: [{{key: a.yaml, connection: c}}]\nspare: [&a [{}], &b [{}], &c [{}], &d [{}], &e [{}]]\n",
        decoded(SPACED),
        ["x"; 10].join(", "),
        ten('a'),
        ten('b'),
        ten('c'),
        ten('d'),
    );
    let rules = Bootstrap::check_rules(&text, &Overrides::default()).rules;
    let told = format!("{rules:?}");
    assert!(told.contains("<name not shown>"), "{told}");
    assert!(!told.contains("<name on line "), "{told}");
}
