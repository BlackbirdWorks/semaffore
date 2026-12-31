//! `Bootstrap::check_rules`: what is told of a file with faults.

use rstest::rstest;
use semaffore_config::{Bootstrap, Overrides};

#[rstest]
fn check_rules_the_repeated_keys_of_a_file_are_cut_at_twenty() {
    let text = "version: 2\n".repeat(31);
    let faults = Bootstrap::check_rules(&text, &Overrides::default()).faults;
    let mut want: Vec<String> = (2..22)
        .map(|line| format!("version: the key is written twice at line {line}"))
        .collect();
    want.push("more faults are not told".to_owned());
    assert_eq!(faults, want);
}

/// A refused role does not hide two readable listeners of one role.
#[rstest]
#[case::one_api_listener("    - {role: api, address: \":2\"}\n", &[])]
#[case::two_api_listeners(
    "    - {role: api, address: \":2\"}\n    - {role: api, address: \":3\"}\n",
    &["server.listeners[2].role: invalid value: the relay serves one api listener, server.listeners[1] is one"]
)]
fn check_rules_a_refused_role_leaves_the_layout_of_the_other_listeners_judged(
    #[case] rest: &str,
    #[case] want: &[&str],
) {
    let text =
        format!("version: 2\nserver:\n  listeners:\n    - {{role: x, address: \":1\"}}\n{rest}");
    let rules = Bootstrap::check_rules(&text, &Overrides::default()).rules;
    let told: Vec<String> = rules
        .into_iter()
        .filter(|rule| rule.contains("the relay serves one"))
        .collect();
    assert_eq!(told, want);
}

/// Missing fields beyond the told ones are counted, and hide no rule.
#[rstest]
fn check_rules_many_missing_fields_are_counted_and_the_rules_still_judged() {
    let text = format!(
        "version: 2\nconnections: {{one: {{type: file, path: .}}}}\nflagSets: {{jitter: 7}}\nflags:\n  sources:\n{}",
        "    - {key: a.yaml}\n".repeat(30)
    );
    let checked = Bootstrap::check_rules(&text, &Overrides::default());
    let missing = |line: &&String| line.contains("missing field `connection`");
    assert_eq!(
        checked.faults.iter().filter(missing).count(),
        20,
        "{checked:?}"
    );
    assert!(
        checked
            .faults
            .iter()
            .any(|line| line == "10 more faults are not told"),
        "{checked:?}"
    );
    assert!(
        checked
            .rules
            .iter()
            .any(|rule| rule.starts_with("flagSets.jitter: ")),
        "{checked:?}"
    );
}

/// A file that lacks more fields than one reading supplies is told as read in part.
#[rstest]
#[cfg_attr(
    miri,
    ignore = "300 incomplete sources, several minutes under Miri; the crate forbids unsafe code; natively checked"
)]
fn check_rules_a_reading_that_lacks_too_much_is_cut_and_says_so() {
    let text = format!(
        "version: 2\nflags:\n  sources:\n{}",
        "    - {}\n".repeat(300)
    );
    let checked = Bootstrap::check_rules(&text, &Overrides::default());
    assert_eq!(
        checked.faults.last().map(String::as_str),
        Some("parts of the file hold more values than are read and are not checked"),
        "{checked:?}"
    );
}

/// What is read holds every refused name as it is told, by its own place, so two that are alike for 64 characters stay
/// two definitions; neither a line nor the part holds one as written.
#[rstest]
fn check_rules_refused_names_keep_their_definitions_and_are_not_shown() {
    let long = "n".repeat(64);
    let text = include_str!("../../fixtures/read_faults_01.txt").replace("@long@", &long);
    let checked = Bootstrap::check_rules(&text, &Overrides::default());
    let part = checked.part.expect("a readable file");
    assert_eq!(part.connections.len(), 4, "{:?}", part.connections.keys());
    assert_eq!(part.exporters.len(), 2, "{:?}", part.exporters.keys());
    let told_name = "<name on line 4 column 3>";
    assert!(part.connections.contains_key(told_name));
    let held = format!("{part:?}");
    assert!(!held.contains("other") && !held.contains(&long), "{held}");
    let sources = &part.flags.as_ref().expect("flags").sources;
    assert_eq!(sources[1].connection, told_name);
    let told = format!("{:?} {:?}", checked.faults, checked.rules);
    assert!(!told.contains("other") && !told.contains(&long), "{told}");
    let shown = format!(
        "{} {}",
        part.connection_name("a:other"),
        part.exporter_name("e:other")
    );
    assert!(!shown.contains("other"), "{shown}");
}

/// A conflict of two TLS sources stands when the values of one of them do not read.
#[rstest]
fn check_rules_a_tls_source_conflict_stands_beside_refused_files() {
    let text = "version: 2\nserver:\n  listeners:\n    - {name: api, address: \":1\", role: api, tls: {certFile: [], keyFile: [], cert: {fromEnv: C}, key: {fromEnv: K}}}\n";
    let checked = Bootstrap::check_rules(text, &Overrides::default());
    assert!(
        checked
            .rules
            .iter()
            .any(|rule| rule.starts_with("server.listeners[0].tls: one source only")),
        "{checked:?}"
    );
}
