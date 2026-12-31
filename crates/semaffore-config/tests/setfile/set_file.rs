//! One table for each public function of the flag set file.

use std::collections::BTreeMap;

use rstest::rstest;
use semaffore_config::{ConfigError, FlagSetDocument, SetFile};
use semaffore_testhelpers::set_file_from_yaml;

/// The refused connection `a b`, told as `<one>`.
fn told() -> BTreeMap<String, String> {
    BTreeMap::from([("a b".to_owned(), "<one>".to_owned())])
}

/// `{K}` stands for the key setting, so that no line holds a value beside it.
fn written(text: &str) -> String {
    text.replace("{K}", "apiKeys")
}

fn read(text: &str) -> SetFile {
    SetFile::from_yaml_told(&written(text), &told()).expect("the file decodes")
}

#[rstest]
#[case::a_name("team", "team/")]
#[case::a_folder_stays("team/", "team/")]
#[case::the_whole_connection("", "")]
#[case::a_nested_name("a/b", "a/b/")]
#[case::the_root("/", "/")]
#[case::a_doubled_slash_stays("team//", "team//")]
fn as_folder(#[case] prefix: &str, #[case] want: &str) {
    let mut prefix = prefix.to_owned();
    semaffore_config::as_folder(&mut prefix);
    assert_eq!(prefix, want);
}

/// The paths of the faults.
#[rstest]
#[case::nothing_set("name: a\n", &["apiKeys"])]
#[case::keys_that_are_filled("{K}: [one, two]\n", &[])]
#[case::public_without_keys("public: true\n", &[])]
#[case::blank_keys_beside_public("{K}: [' ', ' ']\npublic: true\n", &["apiKeys[0]", "apiKeys[1]", "public"])]
fn key_settings_faults(#[case] text: &str, #[case] want: &[&str]) {
    let faults = read(text).key_settings_faults();
    let paths: Vec<&str> = faults.iter().map(|(path, _)| path.as_str()).collect();
    assert_eq!(paths.len(), want.len(), "{faults:?}");
    assert!(want.iter().all(|path| paths.contains(path)), "{faults:?}");
}

/// The number of faults and the places of the keys that read.
#[rstest]
#[case::a_key_that_is_no_text("{K}: [' ', 5]\npublic: true\n", [true, false], 2, &[0])]
#[case::keys_that_are_no_list("{K}: 5\n", [true, false], 0, &[])]
#[case::public_that_is_no_truth("{K}: [one]\npublic: 5\n", [false, true], 0, &[0])]
#[case::no_keys_and_nothing_refused("name: a\n", [false, false], 1, &[])]
fn unread_key_settings(
    #[case] text: &str,
    #[case] refused: [bool; 2],
    #[case] faults: usize,
    #[case] keys: &[usize],
) {
    let (got, read) = SetFile::unread_key_settings(&written(text), refused);
    let places: Vec<usize> = read.iter().map(|(at, _)| *at).collect();
    assert_eq!((got.len(), places.as_slice()), (faults, keys), "{got:?}");
}

/// Whether anything could be read, and the name.
#[rstest]
#[case::beside_an_unknown_key("name: a\ncolour: 1\n", (true, Some("a")))]
#[case::nothing_but_the_name("name: a\n", (true, Some("a")))]
#[case::no_name("colour: 1\n", (true, None))]
#[case::no_mapping("[1]\n", (false, None))]
fn partial(#[case] text: &str, #[case] want: (bool, Option<&str>)) {
    let set = SetFile::partial(text);
    let name = set.as_ref().and_then(|set| set.name.as_deref());
    assert_eq!((set.is_some(), name), want);
}

/// The connection of the first flag entry after the names that nobody declared are told by their place.
fn connection_as_told(text: &str) -> Option<String> {
    let mut set = set_file_from_yaml(text).expect("the file decodes");
    let entries = set.flags.iter_mut().enumerate();
    let entries = entries.map(|(at, entry)| ("flags", at, entry));
    SetFile::tell_undeclared(text, entries, |name| name == "files");
    set.flags.remove(0).connection
}

/// A `connection` that a merge key brings in is told by where it is written.
fn merged(merged: &str) -> String {
    format!(
        "segments:\n  - &base\n    connection: elsewhere\n    key: s.yaml\nflags:\n  - {{<<: {merged}, key: a.yaml}}\n"
    )
}

#[rstest]
#[case::one_mapping(merged("*base"), "<name on line 3 column 17>")]
#[case::a_list_of_mappings(merged("[*base]"), "<name on line 3 column 17>")]
#[case::a_merge_of_a_merge(merged("&next {<<: *base}"), "<name on line 3 column 17>")]
#[case::written_in_the_entry(
    "flags:\n  - {connection: q1, key: a.yaml}\n".to_owned(),
    "<name on line 2 column 18>"
)]
#[case::a_declared_name_stays("flags:\n  - {connection: files, key: a.yaml}\n".to_owned(), "files")]
fn tell_undeclared(#[case] text: String, #[case] want: &str) {
    assert_eq!(connection_as_told(&text).as_deref(), Some(want));
}

#[rstest]
#[case::a_path_that_is_written("name: a\nflags:\n  - {}\n", &["flags[0]", "public"], &[Some(3), None])]
#[case::the_deepest_part_that_is_written("flags:\n  - {}\n", &["flags[0].connection"], &[Some(2)])]
#[case::no_path("name: a\n", &[], &[])]
fn lines_of(#[case] text: &str, #[case] paths: &[&str], #[case] want: &[Option<usize>]) {
    assert_eq!(SetFile::lines_of(text, paths.iter().copied()), want);
}

/// Two files give one text only when they differ in their keys alone.
#[rstest]
#[case::other_keys("name: a\n{K}: [one]\n", "name: a\n{K}: [two, three]\n", true)]
#[case::another_name("name: a\n", "name: b\n", false)]
#[case::public_is_no_part_of_what_is_served("name: a\n", "name: a\npublic: true\n", true)]
#[case::another_entry("flags: [{key: a.yaml}]\n", "flags: [{key: b.yaml}]\n", false)]
fn without_keys(#[case] first: &str, #[case] second: &str, #[case] same: bool) {
    let (first, second) = (read(first).without_keys(), read(second).without_keys());
    assert_eq!(first == second, same, "{first} {second}");
}

/// The connection of the last flag entry, or what kind of refusal.
#[rstest]
#[case::a_file(
    "name: a\nflags:\n  - {connection: files, key: a.yaml}\n",
    Ok(Some("files"))
)]
#[case::a_refused_connection_is_told(
    "flags:\n  - {connection: a b, key: a.yaml}\n",
    Ok(Some("<one>"))
)]
#[case::an_unknown_key("colour: 1\n", Err("yaml"))]
#[case::a_key_that_is_no_text("{K}: [5]\n", Err("keys"))]
#[case::no_document("", Err("invalid"))]
fn from_yaml_told(#[case] text: &str, #[case] want: Result<Option<&str>, &str>) {
    let got = SetFile::from_yaml_told(&written(text), &told())
        .map(|mut set| set.flags.pop().and_then(|entry| entry.connection))
        .map_err(|error| match error {
            ConfigError::Yaml(_) => "yaml",
            ConfigError::SetFileKeys { .. } => "keys",
            ConfigError::Invalid { .. } => "invalid",
            ConfigError::Read(_) | ConfigError::NotSupported { .. } | ConfigError::Many(_) => {
                "another"
            }
        });
    assert_eq!(got, want.map(|connection| connection.map(str::to_owned)));
}

#[rstest]
#[case::a_refused_connection_is_told("flags:\n  - {connection: a b}\n", &["<one>"], 0)]
#[case::beside_an_entry_that_does_not_decode("flags:\n  - {connection: files}\n  - 5\n", &["files"], 0)]
#[case::of_each_list("flags:\n  - {connection: one}\nsegments:\n  - {connection: two}\ncolour: 1\n", &["one"], 1)]
#[case::no_entry("name: a\n", &[], 0)]
fn sound_entries_told(#[case] text: &str, #[case] flags: &[&str], #[case] segments: usize) {
    let [got, other] = SetFile::sound_entries_told(text, &told());
    let connections: Vec<Option<&str>> = got
        .iter()
        .map(|one| one.entry.connection.as_deref())
        .collect();
    let want: Vec<Option<&str>> = flags.iter().copied().map(Some).collect();
    assert_eq!((connections, other.len()), (want, segments));
}

#[rstest]
#[case::a_file_that_decodes("name: a\n", 0)]
#[case::two_unknown_keys("colour: 1\nshape: 2\n", 2)]
#[case::a_value_of_another_type("flags: 5\n", 1)]
fn read_faults(#[case] text: &str, #[case] want: usize) {
    let faults = SetFile::read_faults(text);
    assert_eq!(faults.len(), want, "{faults:?}");
}

/// The number of flag sets, or the path of the refusal (`yaml` for a text the reader does not take).
#[rstest]
#[case::no_set("apiVersion: semaphore/v1\nkind: FlagSet\nflagSets: []\n", Ok(0))]
#[case::one_set("flagSets: [{name: a}]\n", Ok(1))]
#[case::another_version("apiVersion: v2\nflagSets: []\n", Err("apiVersion"))]
#[case::another_kind("kind: Segments\nflagSets: []\n", Err("kind"))]
#[case::a_name_twice("flagSets: [{name: a}, {name: a}]\n", Err("flagSets"))]
#[case::no_document("", Err("flagSets"))]
#[case::not_yaml("flagSets: [\n", Err("yaml"))]
fn from_yaml(#[case] text: &str, #[case] want: Result<usize, &str>) {
    let got = FlagSetDocument::from_yaml(text)
        .map(|document| document.flag_sets.len())
        .map_err(|error| match error {
            ConfigError::Invalid { path, .. } => path,
            ConfigError::Yaml(_) => "yaml".to_owned(),
            other => other.to_string(),
        });
    assert_eq!(
        got.as_ref().map_err(String::as_str),
        want.as_ref().map_err(|path| *path)
    );
}

/// How the Go relay reads it: refused as a set file, refused as no YAML at all, or a set file with nothing in it.
enum Read {
    Refused,
    NotYaml,
    Empty,
}

/// Set files without a document are refused; a null document is a set file with nothing in it.
#[rstest]
#[case::no_bytes("", Read::Refused)]
#[case::blank_lines("\n\n", Read::Refused)]
#[case::spaces("   ", Read::Refused)]
#[case::a_byte_order_mark("\u{feff}", Read::Refused)]
#[case::a_comment("# c\n", Read::Refused)]
#[case::comments_ended_by_cr("# c\r\r# d\r", Read::Refused)]
#[case::comments_ended_by_cr_lf("# c\r\n# d\r\n", Read::Refused)]
#[case::a_next_line_character("\u{85}", Read::Refused)]
#[case::a_line_separator("\u{2028}", Read::Refused)]
#[case::a_null_document("~\n", Read::Empty)]
// `yaml.v3` takes no tab where a node could start: a syntax error, not an empty file
#[case::a_tab("\t\n", Read::NotYaml)]
fn from_yaml_a_set_file_without_a_document_is_read_as_the_go_relay_reads_it(
    #[case] input: &str,
    #[case] want: Read,
) {
    let got = set_file_from_yaml(input);
    match want {
        Read::Empty => assert!(
            matches!(&got, Ok(file) if *file == SetFile::default()),
            "{got:?}"
        ),
        Read::NotYaml => assert!(matches!(got, Err(ConfigError::Yaml(_))), "{got:?}"),
        Read::Refused => assert!(
            matches!(&got, Err(ConfigError::Invalid { path, .. }) if path == "flag set file"),
            "{got:?}"
        ),
    }
}

/// CR, NEL, LS and PS end a comment as LF does: what follows it is the document.
#[rstest]
#[case::cr("# c\rname: s\r")]
#[case::cr_lf("# c\r\nname: s\r\n")]
#[case::nel("# c\u{85}name: s\u{85}")]
#[case::ls("# c\u{2028}name: s")]
#[case::ps("# c\u{2029}name: s")]
fn from_yaml_a_set_file_behind_a_comment_is_read_with_every_line_break(#[case] input: &str) {
    let got = set_file_from_yaml(input);
    assert!(
        matches!(&got, Ok(file) if file.name.as_deref() == Some("s")),
        "{got:?}"
    );
}

/// The public read holds a file to the 64 MiB: no bound of its own replaces the one of the parsed tree.
#[test]
#[cfg_attr(
    miri,
    ignore = "reads 1 MiB of YAML, hours under Miri; this crate forbids unsafe code"
)]
fn a_read_of_a_set_file_bounds_aliased_text() {
    let entry = format!("&e {{key: \"{}\"}}", "k".repeat(1 << 20));
    let text = format!("flags: [{entry}{}]\n", ", *e".repeat(80));
    let [flags, _] = SetFile::sound_entries_told(&text, &BTreeMap::new());
    let kept = flags
        .iter()
        .filter(|one| one.entry.key.as_ref().is_some_and(|key| key.len() > 1))
        .count();
    // the written entry and the aliases of 1 MiB that fit into the bound, of the 80
    assert!((60..=65).contains(&kept), "{kept}");
}
