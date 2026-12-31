//! The bound on the broken rules of one flag.

use super::BOOTSTRAP;
use super::one;
use super::run;
use super::tells;
use rstest::rstest;
use semaffore_testhelpers::write_file;
use std::fmt::Write as _;

/// Broken rules of one flag are cut as its decode faults are, and a line says so; the next flag is told still.
#[rstest]
fn check_cuts_the_broken_rules_of_one_flag_at_twenty() {
    let rules = "    - {query: a eq 1, variation: zz}\n".repeat(25);
    let flags = format!(
        "f:\n  variations: {{a: 1}}\n  targeting:\n{rules}  defaultRule: {{variation: a}}\ng:\n  variations: {{a: 1}}\n"
    );
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in one(&flags) {
        write_file(dir.path(), name, &text);
    }
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    let count = |part: &str| ran.err.lines().filter(|line| line.contains(part)).count();
    let got = [
        count("f.targeting["),
        count("f: 5 more broken rules are not told (named by flagsets/a.yaml)"),
        count("g.defaultRule: missing default rule"),
    ];
    assert_eq!(got, [20, 1, 1], "{}", ran.err);
}

/// Each step adds a rule, and every step judges all of them: two million findings, of which twenty are kept and the
/// rest only counted.
#[rstest]
fn check_counts_the_broken_rules_it_does_not_keep() {
    let mut flags = String::from(
        "f:\n  variations: {a: true}\n  defaultRule: {variation: a}\n  scheduledRollout:\n",
    );
    for step in 0_u32..2000 {
        let (day, hour) = (
            step.checked_div(24).unwrap().saturating_add(1),
            step.checked_rem(24).unwrap(),
        );
        let zero_based = day.saturating_sub(1);
        let (month, day) = (
            zero_based.checked_div(28).unwrap().saturating_add(1),
            zero_based.checked_rem(28).unwrap().saturating_add(1),
        );
        writeln!(
            flags,
            "    - date: 2020-{month:02}-{day:02}T{hour:02}:00:00Z\n      \
             targeting: [{{query: 'k eq \"v\"', progressiveRollout: {{}}}}]"
        )
        .unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in one(&flags) {
        write_file(dir.path(), name, &text);
    }
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    let told: Vec<&str> = ran
        .err
        .lines()
        .filter_map(|line| line.split_once("f.scheduledRollout[").map(|(_, rest)| rest))
        .filter_map(|rest| rest.split_once(']').map(|(step, _)| step))
        .collect();
    // the first twenty are those of the first six steps, and a line is told once
    let mut told = told;
    told.sort_unstable();
    assert_eq!(told, ["0", "1", "2", "3", "4", "5"], "{}", ran.err);
    assert!(
        tells(&ran.err, "f: 2000980 more broken rules are not told"),
        "{}",
        ran.err
    );
}
