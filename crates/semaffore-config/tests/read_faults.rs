//! How much `read_faults` tells of one definition and of one flag.

use rstest::rstest;
use semaffore_config::{Bootstrap, Flags, Overrides, SegmentsDocument};

/// A definition that lists one member thirty times.
fn duplicates() -> String {
    format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: a, members: [{}]}}\n",
        vec!["u"; 30].join(", ")
    )
}

/// A flag with thirty targeting rules that do not read.
fn bad_steps() -> String {
    format!(
        "f:\n  targeting: [{}]\n",
        vec!["{disable: 7}"; 30].join(", ")
    )
}

#[rstest]
fn the_repeated_keys_of_a_file_are_cut_at_twenty() {
    let text = "version: 2\n".repeat(31);
    let faults = Bootstrap::read_faults(&text);
    let mut want: Vec<String> = (2..22)
        .map(|line| format!("version: the key is written twice at line {line}"))
        .collect();
    want.push("more faults are not told".to_owned());
    assert_eq!(faults, want);
}

const KEPT: usize = 10_000;

/// A check keeps the lines of so many repeated keys and only counts the rest, so a repeat past them is counted and
/// not told by its line, whatever stands above it.
#[rstest]
#[case::every_repeat_is_counted(Flags::read_each(&format!("a:\n{}", "  disable: true\n".repeat(KEPT + 31))).1, "10010 more faults are not told")]
#[case::a_repeat_past_the_kept_ones_has_no_line(Flags::read_each(&format!(
                "a:\n  extra:\n{}c:\n{}",
                "    x: 1\n".repeat(KEPT + 1),
                "  disable: true\n".repeat(3),
            ))
            .1, "2 more faults are not told")]
#[cfg_attr(
    miri,
    ignore = "reads over ten thousand lines, too slow for Miri; natively checked"
)]
fn the_repeated_keys_past_the_kept_ones_are_only_counted(
    #[case] told: Vec<String>,
    #[case] last: &str,
) {
    assert_eq!(
        told.last().map(String::as_str),
        Some(last),
        "{} lines",
        told.len()
    );
}

/// A flag whose name has a dot is not taken for the ignored key that would be written the same.
#[rstest]
fn a_dotted_flag_name_is_not_an_ignored_key() {
    let text = format!(
        "a:\n  extra:\n{}a.extra:\n  disable: true\n  disable: true\n",
        "    x: 1\n".repeat(21)
    );
    let line = "a.extra.disable: the key is written twice at line 26";
    assert_eq!(Flags::read_each(&text).1, [line]);
}

/// A refused role does not hide two readable listeners of one role.
#[rstest]
#[case::one_api_listener("    - {role: api, address: \":2\"}\n", &[])]
#[case::two_api_listeners(
    "    - {role: api, address: \":2\"}\n    - {role: api, address: \":3\"}\n",
    &["server.listeners[2].role: invalid value: the relay serves one api listener, server.listeners[1] is one"]
)]
fn a_refused_role_leaves_the_layout_of_the_other_listeners_judged(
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

/// A value that does not decode hides only the rules that depend on it, not every rule of the mapping it is in.
#[rstest]
#[case::a_refused_shard_list(
    "{name: a, connection: m, mode: lookup, lru: {maxEntries: 0, shards: []}}",
    "segments[0].lru.maxEntries: must be at least 1",
    "segments[0].lru:"
)]
#[case::a_refused_mode(
    "{name: a, connection: m, mode: [bad], lru: {maxEntries: 0}}",
    "segments[0].lru.maxEntries: must be at least 1",
    "applies to lookup mode only"
)]
#[case::a_refused_version_key(
    "{name: a, connection: m, version: {interval: 5s, key: [bad]}}",
    "segments[0].version.key:",
    "needs a key"
)]
#[case::a_refused_interval(
    "{name: a, connection: m, version: {value: v, key: k, interval: []}}",
    "value and key are mutually exclusive",
    "not a duration"
)]
fn a_refused_value_hides_only_the_rules_that_depend_on_it(
    #[case] definition: &str,
    #[case] told: &str,
    #[case] hidden: &str,
) {
    let text = format!("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {definition}\n");
    let faults = SegmentsDocument::read_faults(&text).join("\n");
    assert!(faults.contains(told), "{faults}");
    assert!(!faults.contains(hidden), "{faults}");
}

const IGNORED: &str = "extra: {x: 1, x: 2}";

/// A key written twice inside a value that no reader decodes refuses nothing, so it is no fault of the file.
#[rstest]
#[case::segments(SegmentsDocument::read_faults(&format!(
    "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: BAD, members: [a], {IGNORED}}}\n"
)))]
#[case::flags(Flags::read_each(&format!("f:\n  disable: 7\n  {IGNORED}\n")).1)]
fn a_repeated_key_inside_an_ignored_value_is_not_told(#[case] faults: Vec<String>) {
    assert_ne!(faults, Vec::<String>::new());
    assert!(
        faults.iter().all(|fault| !fault.contains("written twice")),
        "{faults:?}"
    );
}

/// Missing fields beyond the told ones are counted, and hide no rule.
#[rstest]
fn many_missing_fields_are_counted_and_the_rules_still_judged() {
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
fn a_reading_that_lacks_too_much_is_cut_and_says_so() {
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
fn refused_names_keep_their_definitions_and_are_not_shown() {
    let long = "n".repeat(64);
    let text = format!(
        "version: 2\nconnections:\n  a: {{type: file, path: .}}\n  \"a:other\": {{type: file, path: x}}\n  \
         {long}1: {{type: file, path: .}}\n  {long}2: {{type: file, path: .}}\n\
         exporters:\n  e: {{kind: valkey, connection: a, eventType: usage}}\n  \"e:other\": {{kind: valkey, connection: a, eventType: usage}}\n\
         flags: {{sources: [{{connection: a, key: f.yaml}}, {{connection: \"a:other\", key: g.yaml}}]}}\n"
    );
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
fn a_tls_source_conflict_stands_beside_refused_files() {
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

/// A value refused below a merge key, or below a list of them, is named as the field of the mapping it is merged into.
#[rstest]
fn a_value_refused_below_a_merge_key_is_named_without_it() {
    let flags = "f: &f\n  variations: {a: 1}\n  defaultRule: [a]\ng:\n  <<: *f\nh:\n  <<: [*f]\n";
    let (_, _, lost) = Flags::read_each(flags);
    assert_eq!(lost, ["f.defaultRule", "g.defaultRule", "h.defaultRule"]);
}

/// Twenty lines and the count of the rest, for one entry and for a file. A repeat below a key that no reader has
/// refuses nothing: it takes no place of the twenty.
#[rstest]
#[case::broken_rules_of_a_definition(SegmentsDocument::read_faults(&duplicates()), "segments[0]: 9 more broken rules are not told")]
#[case::faults_of_a_flag(Flags::read_each(&bad_steps()).1, "f: 10 more faults are not told")]
#[case::a_flag_file(
    Flags::read_each(&format!(
        "a:\n  extra:\n{}  defaultRule: {{variation: on1}}\nc:\n{}",
        "    x: 1\n".repeat(25),
        "  variations: {on1: true}\n".repeat(23)
    ))
    .1,
    "2 more faults are not told"
)]
#[case::a_segments_file(
    SegmentsDocument::read_faults(&format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: a\n    members: [u]\n    extra:\n{}  - name: b\n{}",
        "      x: 1\n".repeat(25),
        "    members: [u]\n".repeat(23),
    )),
    "2 more faults are not told"
)]
#[case::a_segments_file_below_a_key_of_the_file_itself(
    SegmentsDocument::read_faults(&format!(
        "apiVersion: semaphore/v1\nkind: Segments\nextra:\n{}segments:\n  - name: b\n{}",
        "  x: 1\n".repeat(25),
        "    members: [u]\n".repeat(23),
    )),
    "2 more faults are not told"
)]
fn read_faults_are_bounded_and_say_so(#[case] told: Vec<String>, #[case] last: &str) {
    assert_eq!(told.len(), 21, "{told:?}");
    assert_eq!(told.last().map(String::as_str), Some(last));
}
