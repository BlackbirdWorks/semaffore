//! Each class of problem, told as the check tells it and held against the loader of the relay.

use super::BOOTSTRAP;
use super::DEFINED_TWICE;
use super::REJECTED_DEFINITIONS;
use super::UNDEFINED_SEGMENT;
use super::marker;
use super::object_of;
use super::relay_accepts;
use super::run_fixture;
use super::tells;
use rstest::rstest;

#[rstest]
#[tokio::test]
async fn check_tells_each_class_of_problem_as_the_relay_reads_it(
    #[files("tests/check/fixtures/classes/*.yaml")]
    #[mode = str]
    fixture: &str,
) {
    let (case, ran, dir) = run_fixture(fixture);
    let root = dir.path().to_str().unwrap();
    assert_eq!(ran.code, case.code, "{}", ran.err);
    for want in &case.told {
        assert!(tells(&ran.err, want), "{}", ran.err);
    }
    assert!(!ran.err.contains(&marker()), "the marker");
    assert!(!ran.out.contains(&marker()), "the marker");
    assert!(!ran.err.contains('\u{1b}'), "{}", ran.err);
    assert!(
        ran.err
            .lines()
            .all(|line| !line.starts_with("warning: forged")),
        "{}",
        ran.err
    );
    let ok = if case.code == Some(0) {
        "Valid semaffore configuration\n"
    } else {
        ""
    };
    assert_eq!(ran.out, ok);
    let sets = case
        .files
        .iter()
        .filter(|(name, _)| name.starts_with("flagsets/"))
        .count();
    let at_root = BOOTSTRAP.replace("path: .", &format!("path: {root}"));
    let (accepts, invalid, logged) = Box::pin(relay_accepts(&at_root, sets)).await;
    // a rejected definition is the one problem the relay serves without: it starts, and a segment is missing
    let served_without = logged.contains(REJECTED_DEFINITIONS);
    assert_eq!(accepts, case.code == Some(0) || served_without, "the relay");
    for line in invalid.iter().filter(|line| line.contains("/flagsets/")) {
        // a set refused for one of its objects is listed under its own name; a check names the object, with
        // every fault of it
        // and a set file that does not decode by each of its values, in place of the one line of the pass
        let whole = [
            ": the object is not a valid document",
            ": not a flag set file",
        ]
        .iter()
        .find_map(|words| line.split_once(words))
        .filter(|(file, _)| ran.err.contains(&format!("{file}: yaml: ")))
        .map(|(file, _)| format!("{file}: "));
        let told = whole.unwrap_or_else(|| {
            object_of(line).map_or_else(|| line.clone(), |key| format!("error: {key}: "))
        });
        assert!(tells(&ran.err, &told), "{line}: {}", ran.err);
    }
    for words in [UNDEFINED_SEGMENT, REJECTED_DEFINITIONS, DEFINED_TWICE] {
        assert_eq!(
            ran.err.contains(words),
            logged.contains(words),
            "{words}: {logged}"
        );
    }
}
