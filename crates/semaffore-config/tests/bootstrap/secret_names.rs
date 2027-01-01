//! A key or a name that is unknown or refused is told by where it stands, never by what it is, in the start refusal,
//! the ignored keys and the findings of a check.

use proptest::prelude::{prop_assert, prop_assume, proptest};
use semaffore_config::{Bootstrap, Overrides, valid_name};

// Sample names are built at run time from plain words.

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
