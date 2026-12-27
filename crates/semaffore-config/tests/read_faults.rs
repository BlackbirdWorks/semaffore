//! How much `read_faults` tells of one definition and of one flag.

use semaffore_config::{Bootstrap, Flags, Overrides, SegmentsDocument};

struct Case {
    name: &'static str,
    told: Vec<String>,
    last: &'static str,
}

#[test]
fn read_faults_of_one_entry_are_bounded_and_say_so() {
    let duplicates = format!(
        "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: a, members: [{}]}}\n",
        vec!["u"; 30].join(", ")
    );
    let bad_steps = format!(
        "f:\n  targeting: [{}]\n",
        vec!["{disable: 7}"; 30].join(", ")
    );
    let cases = [
        Case {
            name: "broken rules of a definition",
            told: SegmentsDocument::read_faults(&duplicates),
            last: "segments[0]: 9 more broken rules are not told",
        },
        Case {
            name: "faults of a flag",
            told: Flags::read_faults(&bad_steps),
            last: "f: 10 more faults are not told",
        },
    ];
    for case in cases {
        assert_eq!(case.told.len(), 21, "{}", case.name);
        assert_eq!(
            case.told.last().map(String::as_str),
            Some(case.last),
            "{}",
            case.name
        );
    }
}

#[test]
fn the_repeated_keys_of_a_file_are_cut_at_twenty() {
    let text = "version: 2\n".repeat(31);
    let faults = Bootstrap::read_faults(&text);
    let mut want: Vec<String> = (2..22)
        .map(|line| format!("version: the key is written twice at line {line}"))
        .collect();
    want.push("more faults are not told".to_owned());
    assert_eq!(faults, want);
}

/// A check keeps the lines of so many repeated keys and only counts the rest, so a repeat past them is counted and
/// not told by its line, whatever stands above it.
#[test]
#[cfg_attr(
    miri,
    ignore = "reads over ten thousand lines, too slow for Miri; natively checked"
)]
fn the_repeated_keys_past_the_kept_ones_are_only_counted() {
    const KEPT: usize = 10_000;
    let cases = [
        Case {
            name: "every repeat is counted",
            told: Flags::read_each(&format!("a:\n{}", "  disable: true\n".repeat(KEPT + 31))).1,
            last: "10010 more faults are not told",
        },
        Case {
            name: "a repeat past the kept ones has no line",
            told: Flags::read_each(&format!(
                "a:\n  extra:\n{}c:\n{}",
                "    x: 1\n".repeat(KEPT + 1),
                "  disable: true\n".repeat(3),
            ))
            .1,
            last: "2 more faults are not told",
        },
    ];
    for case in cases {
        assert_eq!(
            case.told.last().map(String::as_str),
            Some(case.last),
            "{}: {} lines",
            case.name,
            case.told.len()
        );
    }
}

/// A flag whose name has a dot is not taken for the ignored key that would be written the same.
#[test]
fn a_dotted_flag_name_is_not_an_ignored_key() {
    let text = format!(
        "a:\n  extra:\n{}a.extra:\n  disable: true\n  disable: true\n",
        "    x: 1\n".repeat(21)
    );
    let line = "a.extra.disable: the key is written twice at line 26";
    assert_eq!(Flags::read_each(&text).1, [line]);
}

/// A refused role does not hide two readable listeners of one role.
#[test]
fn a_refused_role_leaves_the_layout_of_the_other_listeners_judged() {
    let listeners = |rest: &str| {
        let text = format!(
            "version: 2\nserver:\n  listeners:\n    - {{role: x, address: \":1\"}}\n{rest}"
        );
        let rules = Bootstrap::check_rules(&text, &Overrides::default()).rules;
        rules
            .into_iter()
            .filter(|rule| rule.contains("the relay serves one"))
            .collect::<Vec<_>>()
    };
    let one = "    - {role: api, address: \":2\"}\n";
    assert_eq!(listeners(one), Vec::<String>::new());
    let two = format!("{one}    - {{role: api, address: \":3\"}}\n");
    assert_eq!(
        listeners(&two),
        [
            "server.listeners[2].role: invalid value: the relay serves one api listener, server.listeners[1] is one"
        ]
    );
}

/// A value that does not decode hides only the rules that depend on it, not every rule of the mapping it is in.
#[test]
fn a_refused_value_hides_only_the_rules_that_depend_on_it() {
    struct Case {
        definition: &'static str,
        told: &'static str,
        hidden: &'static str,
    }
    let cases = [
        Case {
            definition: "{name: a, connection: m, mode: lookup, lru: {maxEntries: 0, shards: []}}",
            told: "segments[0].lru.maxEntries: must be at least 1",
            hidden: "segments[0].lru:",
        },
        Case {
            definition: "{name: a, connection: m, mode: [bad], lru: {maxEntries: 0}}",
            told: "segments[0].lru.maxEntries: must be at least 1",
            hidden: "applies to lookup mode only",
        },
        Case {
            definition: "{name: a, connection: m, version: {interval: 5s, key: [bad]}}",
            told: "segments[0].version.key:",
            hidden: "needs a key",
        },
        Case {
            definition: "{name: a, connection: m, version: {value: v, key: k, interval: []}}",
            told: "value and key are mutually exclusive",
            hidden: "not a duration",
        },
    ];
    for case in cases {
        let text = format!(
            "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {}\n",
            case.definition
        );
        let faults = SegmentsDocument::read_faults(&text).join("\n");
        assert!(faults.contains(case.told), "{}: {faults}", case.definition);
        assert!(
            !faults.contains(case.hidden),
            "{}: {faults}",
            case.definition
        );
    }
}

/// A key written twice inside a value that no reader decodes refuses nothing, so it is no fault of the file.
#[test]
fn a_repeated_key_inside_an_ignored_value_is_not_told() {
    let ignored = "extra: {x: 1, x: 2}";
    let cases = [
        (
            "segments",
            SegmentsDocument::read_faults(&format!(
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {{name: BAD, members: [a], {ignored}}}\n"
            )),
        ),
        (
            "flags",
            Flags::read_faults(&format!("f:\n  disable: 7\n  {ignored}\n")),
        ),
    ];
    for (name, faults) in cases {
        assert!(!faults.is_empty(), "{name}");
        assert!(
            faults.iter().all(|fault| !fault.contains("written twice")),
            "{name}: {faults:?}"
        );
    }
}

/// Missing fields beyond the told ones are counted, and hide no rule.
#[test]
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
#[test]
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

/// Two names that are told alike stay two definitions, and neither shows what was cut.
#[test]
fn names_told_alike_keep_their_definitions() {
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
    assert!(!format!("{:?}", part.connections.keys()).contains("other"));
    let used: Vec<&str> = part
        .flags
        .iter()
        .flat_map(|flags| &flags.sources)
        .map(|entry| entry.connection.as_str())
        .collect();
    let paths: Vec<String> = used
        .iter()
        .map(|name| format!("{:?}", part.connections.get(*name)))
        .collect();
    assert_ne!(paths[0], paths[1], "{used:?}");
    assert!(paths[1].contains("\"x\""), "{paths:?}");
}

/// A conflict of two TLS sources stands when the values of one of them do not read.
#[test]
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
#[test]
fn a_value_refused_below_a_merge_key_is_named_without_it() {
    let flags = "f: &f\n  variations: {a: 1}\n  defaultRule: [a]\ng:\n  <<: *f\nh:\n  <<: [*f]\n";
    let (_, _, lost) = Flags::read_each(flags);
    assert_eq!(lost, ["f.defaultRule", "g.defaultRule", "h.defaultRule"]);
}

/// A repeat below a key that no reader has refuses nothing: it takes no place of the twenty, and the repeats that are
/// past them are counted.
#[test]
fn repeated_keys_below_an_ignored_key_are_not_counted() {
    let ignored = "    x: 1\n".repeat(25);
    let kept = "  variations: {on1: true}\n".repeat(23);
    let cases = [
        Case {
            name: "a flag file",
            told: Flags::read_each(&format!(
                "a:\n  extra:\n{ignored}  defaultRule: {{variation: on1}}\nc:\n{kept}"
            ))
            .1,
            last: "2 more faults are not told",
        },
        Case {
            name: "a segments file",
            told: SegmentsDocument::read_faults(&format!(
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: a\n    members: [u]\n    extra:\n{}  - name: b\n{}",
                "      x: 1\n".repeat(25),
                "    members: [u]\n".repeat(23),
            )),
            last: "2 more faults are not told",
        },
        Case {
            name: "a segments file, below a key of the file itself",
            told: SegmentsDocument::read_faults(&format!(
                "apiVersion: semaphore/v1\nkind: Segments\nextra:\n{}segments:\n  - name: b\n{}",
                "  x: 1\n".repeat(25),
                "    members: [u]\n".repeat(23),
            )),
            last: "2 more faults are not told",
        },
    ];
    for case in cases {
        assert_eq!(case.told.len(), 21, "{}: {:?}", case.name, case.told);
        assert_eq!(
            case.told.last().map(String::as_str),
            Some(case.last),
            "{}",
            case.name
        );
    }
}
