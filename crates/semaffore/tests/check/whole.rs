//! Every fault of every file beside every other, by line and key.

use super::Fixture;
use super::run_fixture;
use rstest::rstest;
use semaffore_config::Bootstrap;
use semaffore_config::Flags;
use semaffore_config::Overrides;
use semaffore_config::SegmentsDocument;
use semaffore_testhelpers::set_file_from_yaml;

/// Each file has several faults that once hid each other, of one class or of several: all of the output is compared, so
/// a fault that is not told, and a line that no fault gives, both fail the case.
#[rstest]
fn check_tells_every_fault_beside_every_other(
    #[files("tests/check/fixtures/whole/*.yaml")]
    #[files("tests/check/fixtures/bootstrap/*.yaml")]
    #[files("tests/check/fixtures/kinds/*.yaml")]
    #[mode = str]
    fixture: &str,
) {
    let (fixture, ran, dir) = run_fixture(fixture);
    let told = ran.err.replace(&format!("{}/", dir.path().display()), "");
    let mut told: Vec<&str> = told.lines().collect();
    told.sort_unstable();
    let mut want = fixture.lines.clone();
    want.sort_unstable();
    assert_eq!(told, want);
    assert_eq!(
        (ran.code, ran.err.contains(&super::marker())),
        (fixture.code, false)
    );
}

/// What the load of one file stops at, in its own words; `None` for a file it reads.
fn load_fault(name: &str, text: &str) -> Option<String> {
    if name == "bootstrap.yaml" {
        let refused = Bootstrap::from_yaml_with(text, &Overrides::default()).err();
        return refused.map(|refused| refused.to_string());
    }
    if name.starts_with("flagsets/") {
        return set_file_from_yaml(text)
            .err()
            .map(|error| error.to_string());
    }
    if text.contains("Segments") {
        let refused = SegmentsDocument::from_yaml_noting(text).err();
        return refused.map(|refused| refused.to_string());
    }
    let refused = Flags::from_yaml_noting(text).err();
    refused.map(|refused| refused.to_string())
}

/// The whole first fault that the load of each file of a row stops at is among those of a check.
#[rstest]
fn check_tells_the_fault_the_start_stops_at(
    #[files("tests/check/fixtures/whole/*.yaml")]
    #[files("tests/check/fixtures/bootstrap/*.yaml")]
    #[files("tests/check/fixtures/together/*.yaml")]
    #[mode = str]
    fixture: &str,
) {
    let (Fixture { files, .. }, ran, _dir) = run_fixture(fixture);
    let mut wrong = Vec::new();
    for (file, text) in &files {
        let Some(first) = load_fault(file, text) else {
            continue;
        };
        // a file that nothing names is not read by either
        let read = file == "bootstrap.yaml" || ran.err.contains(file.as_str());
        // of a repeated key the check names the path, and reads on
        let told = |line: &str| {
            if line.contains("a key is repeated") {
                return ran.err.contains("the key is written twice");
            }
            // of a repeated key in a flag or segments file the load says only where
            let twice = line
                .strip_prefix("decode error at line ")
                .is_some_and(|at| {
                    ran.err
                        .contains(&format!("it is written twice at line {at} "))
                });
            twice || ran.err.contains(line)
        };
        if read && !first.lines().all(told) {
            wrong.push(format!("{file}: the load says {first}\n{}", ran.err));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
