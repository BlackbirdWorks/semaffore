//! One table for each public function of the flag set file.

use rstest::rstest;
use semaffore_config::{ConfigError, FlagSetDocument, SetFile};

/// `{K}` stands for the key setting, so that no line holds a value beside it.
fn written(text: &str) -> String {
    text.replace("{K}", "apiKeys")
}

fn read(text: &str) -> SetFile {
    SetFile::from_yaml(&written(text)).expect("the file decodes")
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

/// The connection of the first flag entry after the names that nobody declared are taken out.
#[rstest]
#[case::written_in_the_entry("flags:\n  - {connection: q1, key: a.yaml}\n", "<name not shown>")]
#[case::a_declared_name_stays("flags:\n  - {connection: files, key: a.yaml}\n", "files")]
fn tell_undeclared(#[case] text: &str, #[case] want: &str) {
    let mut set = SetFile::from_yaml(text).expect("the file decodes");
    SetFile::tell_undeclared(set.flags.iter_mut(), |name| name == "files");
    assert_eq!(set.flags.remove(0).connection.as_deref(), Some(want));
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
    Ok(Some("<name not shown>"))
)]
#[case::an_unknown_key("colour: 1\n", Err("yaml"))]
#[case::a_key_that_is_no_text("{K}: [5]\n", Err("keys"))]
#[case::keys_that_are_no_list("{K}: 5\n", Err("keys"))]
// a text that does not parse says nothing of its keys: the last good content of such a file keeps serving
#[case::an_open_key_list("name: a\n{K}: [", Err("yaml"))]
#[case::an_open_public_list("name: a\npublic: [", Err("yaml"))]
#[case::a_bad_entry_before_an_open_list("{K}: [5]\nflags: [", Err("yaml"))]
#[case::a_bad_entry_beside_a_repeated_key("name: a\n{K}: [5]\nname: a\n", Err("yaml"))]
// YAML 1.2 has no dates: one is the text that is written, and it is the key. The Go relay refuses it.
#[case::a_date_is_a_key("{K}: [2030-01-01]\n", Ok(None))]
#[case::no_document("", Err("invalid"))]
fn from_yaml_set_file(#[case] text: &str, #[case] want: Result<Option<&str>, &str>) {
    let got = SetFile::from_yaml(&written(text))
        .map(|mut set| set.flags.pop().and_then(|entry| entry.connection))
        .map_err(|error| match error {
            ConfigError::Yaml(_) => "yaml",
            ConfigError::SetFileKeys { .. } => "keys",
            ConfigError::Invalid { .. } => "invalid",
            ConfigError::NotSupported { .. } | ConfigError::Many(_) => "another",
        });
    assert_eq!(got, want.map(|connection| connection.map(str::to_owned)));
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

/// A document that is a null is a set file with nothing in it: no key, so the set it served is taken away.
#[rstest]
#[case::a_tilde("~\n")]
#[case::the_word("null\n")]
#[case::a_document_marker("---\n")]
#[case::under_a_comment("# c\n~\n")]
fn from_yaml_a_null_document_is_an_empty_set_file(#[case] input: &str) {
    assert_eq!(SetFile::from_yaml(input).unwrap(), SetFile::default());
}

/// How a text without a set file in it is refused.
enum Read {
    Refused,
    NotYaml,
}

/// Set files without a document are refused.
#[rstest]
#[case::no_bytes("", Read::Refused)]
#[case::blank_lines("\n\n", Read::Refused)]
#[case::spaces("   ", Read::Refused)]
#[case::a_byte_order_mark("\u{feff}", Read::Refused)]
#[case::a_comment("# c\n", Read::Refused)]
#[case::comments_ended_by_cr("# c\r\r# d\r", Read::Refused)]
#[case::comments_ended_by_cr_lf("# c\r\n# d\r\n", Read::Refused)]
#[case::a_next_line_character("\u{85}", Read::NotYaml)]
#[case::a_line_separator("\u{2028}", Read::NotYaml)]
#[case::a_tab("\t\n", Read::Refused)]
fn from_yaml_a_set_file_without_a_document_is_read_as_the_go_relay_reads_it(
    #[case] input: &str,
    #[case] want: Read,
) {
    let got = SetFile::from_yaml(input);
    match want {
        Read::NotYaml => assert!(matches!(got, Err(ConfigError::Yaml(_))), "{got:?}"),
        Read::Refused => assert!(
            matches!(&got, Err(ConfigError::Invalid { path, .. }) if path == "flag set file"),
            "{got:?}"
        ),
    }
}
