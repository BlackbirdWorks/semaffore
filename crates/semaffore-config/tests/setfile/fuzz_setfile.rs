//! Property tests of the flag set file readers (`set_file_from_yaml` of the test helpers, `FuzzDecodeSetFile` in semaphore, and
//! `FlagSetDocument::from_yaml`): no panic, no hang, and a file is read to what it says or refused. A crash found by a
//! run becomes a row of `REGRESSIONS`.

use rstest::rstest;
use semaffore_testhelpers::set_file_from_yaml;
use std::collections::BTreeSet;
use std::time::Duration;

use proptest::prelude::{Strategy, any, prop, prop_assert, prop_assert_eq, proptest};
use semaffore_config::{ApiKey, ConfigError, Entry, FlagSetDocument, SetFile, valid_name};
use semaffore_testhelpers::gofuzz;

const LIMIT: Duration = Duration::from_secs(20);
const STACK: usize = 2 * 1024 * 1024;

/// The longest run of openers tried: the input cap of the fuzz targets' engine (fuzz/targets.yaml).
const NESTING_BYTES: usize = 64 * 1024;
const OPENERS: [&str; 4] = ["[", "{a: ", "- ", "? "];

/// Documents that crashed or hung a run, by name.
const REGRESSIONS: &[(&str, &str)] = &[];

const SEEDS: &[&str] = &[
    include_str!("../fixtures/setfile-s3-valkey.yaml"),
    // rows of `FuzzDecodeSetFile`
    "flags:\n  - {key: ../../etc/passwd}\n  - {key: /abs.yaml}\n  - {key: \"a\\u0000b.yaml\"}\n",
    "name: a\n---\nname: b\n",
    "a: &a [*a, *a]\nflags: *a\n",
    "flags: &f [{key: x.yaml}]\nsegments: *f\n",
    "\u{feff}name: shop\n",
    "{<<,000,{}}",
    "name: n\nflags: [{<<,000,{}}]\n",
    "",
];

/// The seeds, and the flag set document with its key names written in.
fn seeds() -> Vec<String> {
    let document = include_str!("../fixtures/flagset-document.yaml");
    SEEDS
        .iter()
        .map(|seed| (*seed).to_owned())
        .chain([semaffore_testhelpers::fill(document)])
        .collect()
}

/// Read `text` with both readers, twice each.
fn read(text: String) {
    gofuzz::bounded(LIMIT, STACK, move || {
        let file = set_file_from_yaml(&text).ok();
        assert_eq!(
            file,
            set_file_from_yaml(&text).ok(),
            "unstable for {text:?}"
        );
        let document = FlagSetDocument::from_yaml(&text).ok();
        assert_eq!(
            document,
            FlagSetDocument::from_yaml(&text).ok(),
            "unstable for {text:?}"
        );
    })
    .unwrap();
}

fn damaged() -> impl Strategy<Value = String> {
    let pieces = vec![
        "", ":", "- ", "{", "}", "[", "]", "&a ", "*a", "<<: ", "!!str ", "\t", "\"", "'", "\n  ",
        "null", "~", "---\n", "? ",
    ];
    (
        prop::sample::select(seeds()),
        prop::collection::vec(
            (any::<usize>(), 0usize..12, prop::sample::select(pieces)),
            1..4,
        ),
    )
        .prop_map(|(seed, edits)| {
            edits.into_iter().fold(seed, |text, (at, len, piece)| {
                gofuzz::damage(&text, at, len, piece)
            })
        })
}

/// An optional text of an entry or a name, never one that YAML reads as anything but a string.
fn word() -> impl Strategy<Value = Option<String>> {
    prop::option::of("w-[a-z0-9/.]{0,8}")
}

fn entry() -> impl Strategy<Value = Entry> {
    (word(), word(), word()).prop_map(|(connection, key, prefix)| Entry {
        connection,
        key,
        prefix,
    })
}

fn set_file() -> impl Strategy<Value = SetFile> {
    (
        word(),
        prop::collection::vec("w-[a-z]{1,8}".prop_map(ApiKey::from), 0..3),
        prop::collection::vec(entry(), 0..4),
        prop::collection::vec(entry(), 0..4),
        any::<bool>(),
    )
        .prop_map(|(name, api_keys, flags, segments, public)| SetFile {
            name,
            api_keys,
            public,
            flags,
            segments,
        })
}

fn entries(list: &[Entry]) -> String {
    let rows: Vec<String> = list
        .iter()
        .map(|entry| {
            let members: Vec<String> = [
                ("connection", &entry.connection),
                ("key", &entry.key),
                ("prefix", &entry.prefix),
            ]
            .into_iter()
            .filter_map(|(name, value)| value.as_ref().map(|v| format!("{name}: \"{v}\"")))
            .collect();
            format!("{{{}}}", members.join(", "))
        })
        .collect();
    format!("[{}]", rows.join(", "))
}

fn written(file: &SetFile) -> String {
    let keys: Vec<&str> = file.api_keys.iter().map(ApiKey::expose).collect();
    let name = file
        .name
        .as_ref()
        .map_or(String::new(), |name| format!("name: \"{name}\"\n"));
    format!(
        "{name}apiKeys: [{}]\npublic: {}\nflags: {}\nsegments: {}\n",
        keys.join(", "),
        file.public,
        entries(&file.flags),
        entries(&file.segments)
    )
}

proptest! {
    #![proptest_config(semaffore_testhelpers::proptest_config!(300))]

    #[test]
    fn any_text_never_panics(text in if cfg!(miri) { "\\PC{0,40}" } else { "\\PC{0,300}" }) {
        read(text);
    }

    #[test]
    fn a_nearly_valid_file_never_panics(text in damaged()) {
        read(text);
    }

    #[test]
    fn a_nesting_of_any_depth_is_bounded(len in 0usize..if cfg!(miri) { 256 } else { NESTING_BYTES }, open in prop::sample::select(OPENERS.to_vec())) {
        read(format!("flags: {}", nested(open, len)));
    }

    #[test]
    fn a_set_file_reads_to_what_it_says(file in set_file()) {
        let text = written(&file);
        // a connection name that no bootstrap file may declare is held as the line it stands in
        let unnamed = |mut file: SetFile| {
            file.name = file.name.take().map(|name| {
                if name.is_empty() || valid_name(&name) { name } else { "refused".to_owned() }
            });
            for entry in file.flags.iter_mut().chain(&mut file.segments) {
                entry.connection = entry.connection.take().map(|name| {
                    if name.is_empty() || valid_name(&name) {
                        name
                    } else {
                        "refused".to_owned()
                    }
                });
            }
            file
        };
        let read = set_file_from_yaml(&text).ok();
        for entry in read.iter().flat_map(|read| read.flags.iter().chain(&read.segments)) {
            let held = entry.connection.as_deref().unwrap_or_default();
            prop_assert!(held.is_empty() || valid_name(held) || held.starts_with("<name on line "), "{}", held);
        }
        prop_assert_eq!(read.map(unnamed), Some(unnamed(file)));
    }

    #[test]
    fn a_set_file_with_an_unknown_key_is_refused(file in set_file(), extra in "x-[a-z]{0,6}") {
        let text = format!("{}{extra}: 1\n", written(&file));
        let read = set_file_from_yaml(&text);
        prop_assert!(matches!(read, Err(ConfigError::Yaml(_))), "{text:?}: {read:?}");
    }

    #[test]
    fn a_document_is_read_only_with_its_header_and_unique_names(
        version in prop::sample::select(vec!["semaphore/v1", "semaphore/v2"]),
        kind in prop::sample::select(vec!["FlagSet", "Segments"]),
        names in prop::collection::vec("n-[ab]{1,2}", 0..4),
    ) {
        let sets: Vec<String> = names.iter().map(|name| format!("{{name: {name}}}")).collect();
        let text = format!("apiVersion: {version}\nkind: {kind}\nflagSets: [{}]\n", sets.join(", "));
        let unique = names.iter().collect::<BTreeSet<_>>().len() == names.len();
        let read = FlagSetDocument::from_yaml(&text)
            .map(|doc| doc.flag_sets.into_iter().map(|set| set.name).collect::<Vec<_>>())
            .map_err(|error| match error {
                ConfigError::Invalid { path, .. } => path,
                other @ (ConfigError::Yaml(_)
                | ConfigError::Read(_)
                | ConfigError::NotSupported { .. }
                | ConfigError::SetFileKeys { .. }
                | ConfigError::Many(_)) => format!("{other:?}"),
            });
        let want = match (version, kind, unique) {
            ("semaphore/v1", "FlagSet", true) => Ok(names),
            ("semaphore/v1", "FlagSet", false) => Err("flagSets".to_owned()),
            ("semaphore/v1", _, _) => Err("kind".to_owned()),
            _ => Err("apiVersion".to_owned()),
        };
        prop_assert_eq!(read, want);
    }
}

fn nested(open: &str, len: usize) -> String {
    open.chars().cycle().take(len).collect()
}

#[rstest]
#[case::lists("[")]
#[case::mappings("{a: ")]
#[case::block_lists("- ")]
#[case::explicit_keys("? ")]
#[cfg_attr(miri, ignore = "too large for Miri")]
fn a_nesting_of_the_longest_length_is_bounded(#[case] open: &str) {
    read(format!("flags: {}", nested(open, NESTING_BYTES)));
}

#[rstest]
fn the_seeds_and_the_regressions_never_panic() {
    let regressions = REGRESSIONS.iter().map(|(_, text)| (*text).to_owned());
    for text in seeds().into_iter().chain(regressions) {
        read(text);
    }
}
