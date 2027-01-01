//! A key or a name that is unknown or refused is told by where it stands, never by what it is, in the start refusal,
//! the ignored keys and the findings of a check.

use proptest::prelude::{prop_assert, prop_assume, proptest};
use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides, Place, SetFile, Told, valid_name};

// Sample names are built at run time from plain words.
const SPACED: [&str; 2] = ["CorrectHorse", "BatteryStaple"];

proptest! {
    #![proptest_config(semaffore_testhelpers::proptest_config!(256))]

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
            format!("{started} {:?}", checked.rules)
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

/// An element that was taken out of a list moves the ones after it up: each is still told by its own line.
#[rstest]
fn a_set_file_entry_after_one_taken_out_is_told_by_its_own_line() {
    let name = SPACED.join(" ");
    let text = format!(
        "name: a\nflags:\n  - {{key: a.yaml, connection: \"{name}\"}}\n  - [1]\n  - {{key: b.yaml, connection: \"{name}\"}}\n"
    );
    let set = SetFile::partial(&text).expect("a mapping");
    let told: Vec<_> = set.flags.into_iter().map(|one| one.connection).collect();
    let want = [3, 5].map(|line| Some(Told::at(Place::At(line, 31)).to_string()));
    assert_eq!(told, want);
}
