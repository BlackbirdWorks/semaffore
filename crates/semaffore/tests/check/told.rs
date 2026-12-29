//! What a check says and what it leaves unsaid about refused values.

use super::run;
use super::run_fixture;
use rstest::rstest;
use semaffore_testhelpers::write_file;

/// What each fixture says a check tells and leaves unsaid.
#[rstest]
fn check(
    #[files("tests/check/fixtures/told/*.yaml")]
    #[mode = str]
    fixture: &str,
) {
    let (fixture, ran, _dir) = run_fixture(fixture);
    assert_eq!(
        fixture.differences(&ran),
        Vec::<String>::new(),
        "{}",
        ran.err
    );
}

/// Faults by the thousand: the cut is counted, the rules beside them are told and no line says what is false.
#[rstest]
#[case::sources_with_an_unknown_key(
    "",
    "    - {connection: control, prefix: flagsets/, colour: red}\n",
    "    - {connection: nowhere, prefix: flagsets/}\n",
    &["980 more faults are not told", "flagSets.jitter", "\"<name on line 1007 column 20>\" is not a connection"]
)]
#[case::connections_with_an_unknown_key(
    "  c$AT: {type: file, path: ., colour: red}\n",
    "",
    "    - {connection: control, prefix: flagsets/}\n",
    &["980 more faults are not told", "flagSets.jitter"]
)]
fn check_of_a_thousand_faulty_entries_tells_every_rule_and_no_false_line(
    #[case] connection: &str,
    #[case] source: &str,
    #[case] last: &str,
    #[case] want: &[&str],
) {
    let connections: String = (0..1000)
        .map(|at| connection.replace("$AT", &at.to_string()))
        .collect();
    let sources = source.repeat(1000);
    let text = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: .}}\n{connections}flagSets:\n  jitter: 7\n  sources:\n{sources}{last}"
    );
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", &text);
    let ran = run(&[&format!("{}/bootstrap.yaml", dir.path().display())]);
    let missing: Vec<&&str> = want
        .iter()
        .filter(|part| !ran.err.contains(**part))
        .collect();
    assert_eq!(
        (missing, ran.err.contains("neither")),
        (Vec::new(), false),
        "{}",
        ran.err
    );
}

/// A connection with a refused name that holds no files: each line that tells it names the bootstrap file.
#[rstest]
#[case::it_decodes("{type: valkey, addresses: ['h:1']}", false)]
#[case::it_does_not_decode("5", true)]
fn every_line_of_a_refused_connection_without_files_names_the_bootstrap_file(
    #[case] entry: &str,
    #[case] folder_given: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    let text = format!(
        "version: 2\nconnections:\n  control: {{type: file, path: .}}\n  \"a b\": {entry}\nflagSets:\n  sources:\n    - {{connection: control, prefix: flagsets/}}\n"
    );
    write_file(dir.path(), "bootstrap.yaml", &text);
    write_file(
        dir.path(),
        "flagsets/a.yaml",
        "public: true\nflags:\n  - {connection: \"a b\", key: a.yaml}\n",
    );
    let root = dir.path().to_str().unwrap();
    let boot = format!("{root}/bootstrap.yaml");
    let folder = format!("control={root}");
    let ran = if folder_given {
        run(&[&boot, "--connection-folder", &folder])
    } else {
        run(&[&boot, root])
    };
    assert!(!format!("{}{}", ran.out, ran.err).contains("a b"));
    let of_set: Vec<&str> = ran
        .err
        .lines()
        .filter(|line| line.contains("flagsets/a.yaml"))
        .collect();
    let named = format!("(the name is in {root}/bootstrap.yaml)");
    assert_eq!(of_set.len(), 2, "{}", ran.err);
    assert!(
        of_set.iter().all(|line| line.ends_with(&named)),
        "{}",
        ran.err
    );
}
