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
    &["unknown key 20 of 1000", "flagSets.jitter", "flagSets.sources[1000].connection"]
)]
#[case::connections_with_an_unknown_key(
    "  c$AT: {type: file, path: ., colour: red}\n",
    "",
    "    - {connection: control, prefix: flagsets/}\n",
    &["unknown field", "line 4"]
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
