//! Several faults at once, and the bound on the broken rules of a flag set file.

use super::BOOTSTRAP;
use super::run;
use super::run_fixture;
use rstest::rstest;
use semaffore_testhelpers::write_file;

#[rstest]
fn check_cuts_the_broken_rules_of_a_flag_set_file_at_twenty() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let entries = "  - {}\n".repeat(25);
    let set = format!("public: true\nflags:\n{entries}");
    write_file(dir.path(), "flagsets/a.yaml", &set);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    assert_eq!(ran.code, Some(1), "{}", ran.err);
    let told = ran.err.replace(&format!("{root}/"), "");
    let mut told: Vec<&str> = told
        .lines()
        .filter(|line| line.contains("flags[") || line.contains("are not told"))
        .collect();
    told.sort_unstable();
    let mut want: Vec<String> = (0_usize..20)
        .map(|at| {
            let line = at.saturating_add(3);
            format!("error: control/flagsets/a.yaml: line {line}: flags[{at}]: each entry sets exactly one of key and prefix")
        })
        .collect();
    want.push("error: control/flagsets/a.yaml: 5 more broken rules are not told".to_owned());
    want.sort_unstable();
    assert_eq!(told, want);
}

/// Several faults written at once: what each fixture says is told, and what is not.
#[rstest]
fn check_tells_every_fault_at_once(
    #[files("tests/check/fixtures/together/*.yaml")]
    #[files("tests/check/fixtures/together_files/*.yaml")]
    #[mode = str]
    fixture: &str,
) {
    let (mut fixture, ran, _dir) = run_fixture(fixture);
    fixture.code = None;
    fixture.untold.push(super::marker());
    assert_eq!(
        fixture.differences(&ran),
        Vec::<String>::new(),
        "{}",
        ran.err
    );
    assert_ne!(ran.code, Some(2), "{}", ran.err);
}
