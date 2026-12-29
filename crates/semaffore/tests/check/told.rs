//! What a check says and what it leaves unsaid about refused values.

use super::BOOTSTRAP;
use super::FLAG;
use super::PUBLIC;
use super::marker;
use super::one;
use super::run;
use super::set;
use rstest::rstest;
use semaffore_testhelpers::write_file;

/// Faults by the thousand: the cut is counted, the rules beside them are told and no line says what is false.
#[test]
fn check_of_a_thousand_faulty_entries_tells_every_rule_and_no_false_line() {
    let sources = "    - {connection: control, prefix: flagsets/, colour: red}\n".repeat(1000);
    let connections: String = (0..1000)
        .map(|at| {
            [
                "  c",
                &at.to_string(),
                ": {type: file, path: ., colour: red}\n",
            ]
            .concat()
        })
        .collect();
    let many = [
        (
            "sources with an unknown key",
            format!(
                "version: 2\nconnections:\n  control: {{type: file, path: .}}\nflagSets:\n  jitter: 7\n  sources:\n{sources}    - {{connection: nowhere, prefix: flagsets/}}\n"
            ),
            vec![
                "980 more faults are not told",
                "flagSets.jitter",
                "\"<name on line 1007 column 20>\" is not a connection",
            ],
        ),
        (
            "connections with an unknown key",
            format!(
                "version: 2\nconnections:\n  control: {{type: file, path: .}}\n{connections}flagSets:\n  jitter: 7\n  sources:\n    - {{connection: control, prefix: flagsets/}}\n"
            ),
            vec!["980 more faults are not told", "flagSets.jitter"],
        ),
    ];
    for (name, text, want) in many {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "bootstrap.yaml", &text);
        let root = dir.path().to_str().unwrap();
        let ran = run(&[&format!("{root}/bootstrap.yaml")]);
        let missing: Vec<&str> = want
            .into_iter()
            .filter(|part| !ran.err.contains(part))
            .collect();
        assert_eq!(missing, Vec::<&str>::new(), "{name}: {}", ran.err);
        assert!(!ran.err.contains("neither"), "{name}: {}", ran.err);
    }
}

/// Below a secret setting a key name is data of the caller too: a line names the setting and says that a key there is
/// not allowed.
#[test]
fn check_tells_no_key_below_a_secret_setting() {
    let marker = marker();
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_str().unwrap();
    let text = format!(
        "{BOOTSTRAP}auth:\n  adminKeys:\n    - {{{marker}: null}}\n    - {{{marker}: 1, {marker}: 2}}\n"
    );
    write_file(dir.path(), "bootstrap.yaml", &text);
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    assert_eq!(ran.code, Some(1), "{}", ran.err);
    assert!(!ran.err.contains(&marker), "{}", ran.err);
    assert!(!ran.out.contains(&marker), "{}", ran.out);
    for want in [
        "auth.adminKeys[1]: a key there is not allowed: it is written twice at line",
        "(auth.adminKeys[0], line 9: a key there is not allowed)",
    ] {
        assert!(ran.err.contains(want), "{want}: {}", ran.err);
    }
}

/// An empty percentage of a rule of a scheduled step that only a refused share makes is not told; that of another rule
/// of the same step is.
#[test]
fn check_tells_a_scheduled_percentage_rule_only_where_no_refused_share_makes_it() {
    let step = "  variations: {a: 1}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - date: 2030-01-01T00:00:00Z\n";
    let flags = format!(
        "f:\n{step}      defaultRule:\n        percentage: {{a: nope}}\ng:\n{step}      targeting:\n        - {{query: a eq 1, percentage: {{a: nope}}}}\nh:\n{step}      defaultRule:\n        percentage: {{a: nope}}\n      targeting:\n        - {{query: a eq 1, percentage: {{}}}}\ni:\n{step}      targeting:\n        - 7\n        - {{query: a eq 1, percentage: {{a: 0, b: nope}}}}\n        - {{query: a eq 1, percentage: {{a: 0}}}}\n"
    );
    let dir = tempfile::tempdir().unwrap();
    for (name, text) in one(&flags) {
        write_file(dir.path(), name, &text);
    }
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    let count = |part: &str| ran.err.lines().filter(|line| line.contains(part)).count();
    let got = ["f", "g", "h", "i"]
        .map(|flag| count(&format!("{flag}.scheduledRollout[0]: invalid percentages")));
    assert_eq!(got, [0, 0, 1, 1], "{}", ran.err);
}

/// A refused value is told once; no rule judges the value that stands in for it while the file is read on.
#[test]
fn check_tells_nothing_of_the_value_that_stands_for_a_refused_one() {
    struct Case {
        name: &'static str,
        added: &'static str,
        refused: &'static str,
        absent: &'static str,
    }
    let cases = [
        Case {
            name: "a database number that does not read, on a cluster",
            added: "  cache: {type: valkey, addresses: [\"a:1\", \"b:2\"], db: x}\n",
            refused: "connections.cache.db",
            absent: "a cluster has no database number",
        },
        Case {
            name: "a tls.enable that does not read, beside a bundle",
            added: "  cache: {type: valkey, addresses: [\"a:1\"], tls: {enable: x, caBundleFile: ca.pem}}\n",
            refused: "connections.cache.tls.enable",
            absent: "tls.enable is false",
        },
        Case {
            name: "a role that does not read, before the api listener",
            added: "server:\n  listeners:\n    - {name: one, role: x, address: \":1031\"}\n    - {name: two, role: api, address: \":1032\"}\n",
            refused: "server.listeners[0].role",
            absent: "api listener",
        },
        Case {
            name: "a role that does not read, before the listener without one",
            added: "server:\n  listeners:\n    - {name: one, role: x, address: \":1031\"}\n    - {name: two, address: \":1032\"}\n",
            refused: "server.listeners[0].role",
            absent: "api listener",
        },
    ];
    for case in cases {
        let dir = tempfile::tempdir().unwrap();
        let (connections, sets) = BOOTSTRAP.split_once("flagSets:").unwrap();
        let text = if case.added.starts_with("server:") {
            format!("{BOOTSTRAP}{}", case.added)
        } else {
            format!("{connections}{}flagSets:{sets}", case.added)
        };
        write_file(dir.path(), "bootstrap.yaml", &text);
        let ran = run(&[&format!("{}/bootstrap.yaml", dir.path().display())]);
        assert_eq!(
            (
                ran.err.contains(case.refused),
                ran.err.contains(case.absent)
            ),
            (true, false),
            "{}: {}",
            case.name,
            ran.err
        );
    }
}

/// A set file with neither `apiKeys` nor `public` has one fault, told once.
#[test]
fn check_tells_a_set_file_without_keys_once() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    write_file(
        dir.path(),
        "flagsets/a.yaml",
        "flags:\n  - key: flags/a.yaml\n",
    );
    write_file(dir.path(), "flags/a.yaml", FLAG);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    let told = ran
        .err
        .lines()
        .filter(|line| line.contains("flag set has no API keys"))
        .count();
    assert_eq!((ran.code, told), (Some(1), 1), "{}", ran.err);
}

/// One folder of several that cannot be read leaves the others unread, and the check says so for each.
#[test]
fn check_names_the_folders_it_does_not_read_beside_a_missing_one() {
    let dir = tempfile::tempdir().unwrap();
    let text = "version: 2\nconnections:\n  one: {type: file, path: .}\n  two: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: one, prefix: src/}\n    - {connection: two, prefix: src/}\n";
    write_file(dir.path(), "bootstrap.yaml", text);
    write_file(dir.path(), "there/src/a.yaml", PUBLIC);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[
        &format!("{root}/bootstrap.yaml"),
        "--connection-folder",
        &format!("one={root}/missing"),
        "--connection-folder",
        &format!("two={root}/there"),
    ]);
    let want = "not checked: the files of the folder of two: another folder cannot be read";
    assert_eq!(
        (ran.code, ran.err.contains(want)),
        (Some(1), true),
        "{}",
        ran.err
    );
}

/// The warnings the start gives from the file alone are warnings of a check too.
#[test]
fn check_warns_of_what_the_start_warns_of() {
    let dir = tempfile::tempdir().unwrap();
    let (connections, sets) = BOOTSTRAP.split_once("flagSets:").unwrap();
    let text = format!(
        "{connections}  cache: {{type: valkey, addresses: [\"a:1\"], password: {{fromEnv: PW}}}}\nflagSets:{sets}server:\n  listeners:\n    - {{name: api, address: \":1031\", maxConnections: 5}}\n"
    );
    write_file(dir.path(), "bootstrap.yaml", &text);
    let ran = run(&[&format!("{}/bootstrap.yaml", dir.path().display())]);
    let told = [
        "connections.cache: valkey password is sent without TLS",
        "maxConnections is set on the only listener",
    ]
    .map(|words| ran.err.contains(words));
    assert_eq!((ran.code, told), (Some(0), [true, true]), "{}", ran.err);
}

/// A check tells each of these once, and tells all of them.
#[test]
fn check_tells_each_rule_of_an_exporter_and_of_a_slash_once() {
    let dir = tempfile::tempdir().unwrap();
    let (connections, sets) = BOOTSTRAP.split_once("flagSets:").unwrap();
    let text = format!(
        "{connections}  c: {{type: valkey, addresses: [\"a:1\"]}}\nflagSets:{sets}exporters:\n  u: {{kind: valkey, eventType: usage, connection: c, hourlyBuckets: false, dailyBuckets: false, keyPrefix: \"a{{\"}}\n"
    );
    write_file(dir.path(), "bootstrap.yaml", &text);
    let file = "public: true\nflags:\n  - key: /flags/a.yaml\n";
    write_file(dir.path(), "flagsets/a.yaml", file);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    let count = |words: &str| ran.err.lines().filter(|line| line.contains(words)).count();
    let got = [
        "hourlyBuckets and dailyBuckets cannot both be false",
        "keyPrefix must not hold a brace",
        "must not start with a slash",
    ]
    .map(count);
    assert_eq!(got, [1, 1, 1], "{}", ran.err);
}

/// A file that loads has its findings told as they come, so each fault of an exporter is noted once at its source.
#[test]
fn check_tells_each_fault_of_an_exporter_of_a_loaded_file_once() {
    let cases = [
        ("a bad prefix alone", "keyPrefix: \"a{\"", [0, 1]),
        (
            "both buckets off",
            "hourlyBuckets: false, dailyBuckets: false",
            [1, 0],
        ),
        (
            "both faults",
            "hourlyBuckets: false, dailyBuckets: false, keyPrefix: \"a{\"",
            [1, 1],
        ),
    ];
    let dir = tempfile::tempdir().unwrap();
    let (connections, sets) = BOOTSTRAP.split_once("flagSets:").unwrap();
    for (name, settings, want) in cases {
        let text = format!(
            "{connections}  c: {{type: valkey, addresses: [\"a:1\"]}}\nflagSets:{sets}exporters:\n  u: {{kind: valkey, eventType: usage, connection: c, {settings}}}\n"
        );
        write_file(dir.path(), "bootstrap.yaml", &text);
        let ran = run(&[&format!("{}/bootstrap.yaml", dir.path().display())]);
        let count = |words: &str| ran.err.lines().filter(|line| line.contains(words)).count();
        let got = [
            "hourlyBuckets and dailyBuckets cannot both be false",
            "keyPrefix must not hold a brace",
        ]
        .map(count);
        assert_eq!((ran.code, got), (Some(1), want), "{name}: {}", ran.err);
    }
}

/// A warning of the start is not told from the value that stands in for a refused one.
#[test]
fn check_warns_of_nothing_that_a_refused_value_decides() {
    const VALKEY: &str = "cache: {type: valkey, addresses: [\"a:1\"], password: {fromEnv: PW}";
    let cases = [
        (
            "a refused tls.enable",
            format!("{VALKEY}, tls: {{enable: x}}}}"),
            "{name: api, address: \":1031\"}",
            [false, false],
        ),
        (
            "a refused tls block",
            format!("{VALKEY}, tls: 5}}"),
            "{name: api, address: \":1031\"}",
            [false, false],
        ),
        (
            "a refused role of the other listener",
            format!("{VALKEY}}}"),
            "{name: api, address: \":1031\", maxConnections: 5}\n    - {name: ops, role: opps, address: \":1032\"}",
            [true, false],
        ),
        (
            "a listener that is not read",
            format!("{VALKEY}, tls: {{enable: true}}}}"),
            "{name: api, address: \":1031\", maxConnections: 5}\n    - ops",
            [false, false],
        ),
        (
            "a limit on a second api listener, which the start never serves",
            format!("{VALKEY}, tls: {{enable: true}}}}"),
            "{name: api, address: \":1031\"}\n    - {name: two, address: \":1032\", maxConnections: 5}",
            [false, false],
        ),
        (
            "a refused value elsewhere",
            format!("{VALKEY}, database: x}}"),
            "{name: api, address: \":1031\", maxConnections: 5}",
            [true, true],
        ),
    ];
    let dir = tempfile::tempdir().unwrap();
    let (connections, sets) = BOOTSTRAP.split_once("flagSets:").unwrap();
    for (name, connection, listeners, want) in cases {
        let text = format!(
            "{connections}  {connection}\nflagSets:{sets}server:\n  listeners:\n    - {listeners}\n"
        );
        write_file(dir.path(), "bootstrap.yaml", &text);
        let ran = run(&[&format!("{}/bootstrap.yaml", dir.path().display())]);
        let told = [
            "valkey password is sent without TLS",
            "maxConnections is set on the only listener",
        ]
        .map(|words| ran.err.contains(words));
        assert_eq!((ran.code, told), (Some(1), want), "{name}: {}", ran.err);
    }
}

/// What a check says of a refused file, or of two entries named alike, names the right place and says it once.
#[test]
fn check_names_the_place_the_file_has() {
    let dir = tempfile::tempdir().unwrap();
    let (connections, sets) = BOOTSTRAP.split_once("flagSets:").unwrap();
    let text = format!(
        "{connections}  v: {{type: valkey, addresses: [\"a:1\"], client: {{Dialer: {{Timeout: 5s}}}}}}\nflagSets:{sets}server:\n  listeners:\n    - ops\n    - {{name: api, address: \":1031\"}}\n"
    );
    write_file(dir.path(), "bootstrap.yaml", &text);
    let ran = run(&[&format!("{}/bootstrap.yaml", dir.path().display())]);
    let got = [
        "server.listeners[1].address: the address is not bound",
        "ignored: connections.v.client.Dialer",
        "connections.v.client.Dialer.Timeout: use timeouts.connect",
    ]
    .map(|words| ran.err.contains(words));
    assert_eq!(got, [true, false, true], "{}", ran.err);
}

/// Every key of one refusal is told as refused, and none of them as ignored too. Each is an option that the client
/// library documents, so it is named.
#[test]
fn check_tells_no_refused_key_as_ignored() {
    let cases: [(&str, &str, &[&str]); 3] = [
        (
            "two refused keys",
            "{Password: x, Username: y}",
            &["Password", "Username"],
        ),
        (
            "three refused keys",
            "{ReplicaOnly: true, Password: x, Dialer: {Timeout: 5s}}",
            &["ReplicaOnly", "Password", "Dialer"],
        ),
        (
            "a wrong item of a list",
            "{clientSetInfo: [1], clientTrackingOptions: [2]}",
            &["clientSetInfo", "clientTrackingOptions"],
        ),
    ];
    let dir = tempfile::tempdir().unwrap();
    let (connections, sets) = BOOTSTRAP.split_once("flagSets:").unwrap();
    for (name, client, keys) in cases {
        let text = format!(
            "{connections}  v: {{type: valkey, addresses: [\"a:1\"], client: {client}}}\nflagSets:{sets}"
        );
        write_file(dir.path(), "bootstrap.yaml", &text);
        let ran = run(&[&format!("{}/bootstrap.yaml", dir.path().display())]);
        let refused = ran
            .err
            .lines()
            .filter(|line| line.contains("connections.v.client."))
            .count();
        assert!(refused >= keys.len(), "{name}: {}", ran.err);
        assert!(
            !ran.err.contains("ignored: connections.v.client"),
            "{name}: {}",
            ran.err
        );
        for key in keys {
            assert!(ran.err.contains(key), "{name}: {key}: {}", ran.err);
        }
    }
}

/// A flag whose name reads like a place of another finding keeps its own fault.
#[test]
fn check_keeps_the_fault_of_a_flag_named_like_a_place() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let flags = "'line 2[0]: foo': {variations: {a: 1}}\nfoo: {variations: {a: 1}}\n";
    write_file(dir.path(), "flags/a.yaml", flags);
    write_file(
        dir.path(),
        "flagsets/a.yaml",
        "public: true\nflags:\n  - key: flags/a.yaml\n",
    );
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    let told = ran
        .err
        .lines()
        .filter(|line| line.contains("foo.defaultRule: missing default rule"))
        .count();
    assert_eq!(told, 2, "{}", ran.err);
}

/// A check binds no address and, without a folder, reads no flag file: it says both.
#[test]
fn check_says_what_it_neither_binds_nor_reads() {
    struct Case<'a> {
        name: &'static str,
        args: Vec<&'a str>,
        want: [bool; 2],
    }
    let dir = tempfile::tempdir().unwrap();
    let listener = "server:\n  listeners:\n    - {name: api, address: \":1031\"}\n";
    write_file(
        dir.path(),
        "bootstrap.yaml",
        &format!("{BOOTSTRAP}{listener}"),
    );
    write_file(dir.path(), "flagsets/a.yaml", &set(PUBLIC, "flags/a.yaml"));
    let bootstrap = format!("{}/bootstrap.yaml", dir.path().display());
    let folder = dir.path().display().to_string();
    let lines = [
        "not checked: server.listeners[0].address: the address is not bound",
        "not checked: the flag files: no folder is given",
    ];
    let cases = [
        Case {
            name: "the file alone",
            args: vec![&bootstrap],
            want: [true, true],
        },
        Case {
            name: "with the folder",
            args: vec![&bootstrap, &folder],
            want: [true, false],
        },
    ];
    for case in cases {
        let ran = run(&case.args);
        let told = lines.map(|line| ran.err.contains(line));
        assert_eq!(told, case.want, "{}: {}", case.name, ran.err);
    }
}

/// JSON text is read through the same tree as YAML: of a key written twice below a value, the key is not named.
#[test]
fn check_names_no_key_below_a_value_of_a_json_flag_file() {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    write_file(dir.path(), "flagsets/a.yaml", &set(PUBLIC, "flags/a.yaml"));
    let file = r#"{"a":{"variations":{"on1":{"member-zz":1,"member-zz":2}},"defaultRule":{"variation":"on1"}}}"#;
    write_file(dir.path(), "flags/a.yaml", file);
    let folder = dir.path().display().to_string();
    let ran = run(&[&format!("{folder}/bootstrap.yaml"), &folder]);
    let told =
        "flags/a.yaml: a.variations.on1: a key there is not allowed: it is written twice at line 1";
    assert_eq!(
        (
            ran.code,
            ran.err.contains(told),
            ran.err.contains("member-zz")
        ),
        (Some(1), true, false),
        "{}",
        ran.err
    );
}

#[test]
fn check_reports_a_broken_segment_query_of_a_scheduled_step() {
    let dir = tempfile::tempdir().unwrap();
    let flag = "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - date: 2030-01-01T00:00:00Z\n      targeting:\n        - {name: vip, query: 'plan eqq \"pro\" and targetingKey in segment(\"beta\")', variation: b}\n";
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    write_file(dir.path(), "flagsets/a.yaml", &set(PUBLIC, "flags/a.yaml"));
    write_file(dir.path(), "flags/a.yaml", flag);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    assert_eq!(ran.code, Some(1), "{}", ran.err);
    assert!(
        ran.err.contains("f.scheduledRollout[0]: invalid query"),
        "{}",
        ran.err
    );
}

/// A value that the file does not write has no name: no line stands for one.
#[rstest]
#[case::a_source_without_a_connection("    - {prefix: b/}\n", "")]
#[case::a_source_with_an_empty_connection("    - {connection: \"\", prefix: b/}\n", "")]
#[case::a_set_file_entry_with_an_empty_connection(
    "",
    "  - {connection: \"\", key: flags/a.yaml}\n"
)]
#[case::a_set_file_entry_with_an_unknown_key("", "  - {key: flags/a.yaml, colour: 1}\n")]
fn check_tells_no_name_for_a_value_that_is_not_written(#[case] source: &str, #[case] entry: &str) {
    let dir = tempfile::tempdir().unwrap();
    // a refused value beside it, so that the reader also takes the file apart
    let text = BOOTSTRAP.replacen("flagSets:\n", "flagSets:\n  jitter: 7\n", 1);
    write_file(dir.path(), "bootstrap.yaml", &format!("{text}{source}"));
    write_file(dir.path(), "flags/a.yaml", FLAG);
    let set = format!("public: maybe\nflags:\n  - key: flags/a.yaml\n{entry}");
    write_file(dir.path(), "flagsets/a.yaml", &set);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
    assert!(!ran.err.contains("<name not shown>"), "{}", ran.err);
}

/// A key written twice is named where the schema knows it, and told by its line where not.
#[rstest]
#[case::a_setting_of_the_file("version: 2\n", "bootstrap file: version: the key is written twice")]
#[case::a_key_no_setting_has(
    "colour: 1\ncolour: 2\n",
    "bootstrap file: <name on line 8 column 1>: the key is written twice"
)]
fn check_names_a_repeated_key_the_schema_knows(#[case] more: &str, #[case] want: &str) {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", &format!("{BOOTSTRAP}{more}"));
    let ran = run(&[&format!("{}/bootstrap.yaml", dir.path().display())]);
    assert!(ran.err.contains(want), "{}", ran.err);
}

/// A flag set without a `name` takes it from the file name, which no reader has refused: it is told escaped.
#[rstest]
#[case::quote("a\"b", r#""a\"b""#)]
#[case::backslash("a\\b", r#""a\\b""#)]
fn a_set_name_from_the_file_name_is_escaped(#[case] stem: &str, #[case] told: &str) {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let set = set(PUBLIC, "flags/a.yaml");
    write_file(dir.path(), &format!("flagsets/{stem}.yaml"), &set);
    write_file(dir.path(), "flags/a.yaml", FLAG);
    let bootstrap = dir.path().join("bootstrap.yaml");
    let ran = run(&[bootstrap.to_str().unwrap(), dir.path().to_str().unwrap()]);
    let wanted = format!("the flag set name {told} does not match");
    assert!(ran.err.contains(&wanted), "{}", ran.err);
}

/// A connection that the file declares and that is not read is declared all the same: a set file may name it.
#[test]
fn check_tells_a_declared_connection_that_is_not_read() {
    let dir = tempfile::tempdir().unwrap();
    let text = BOOTSTRAP.replacen("flagSets:\n", "  spare: 5\nflagSets:\n", 1);
    write_file(dir.path(), "bootstrap.yaml", &text);
    write_file(dir.path(), "flags/a.yaml", FLAG);
    let set = "public: true\nflags:\n  - {connection: spare, key: flags/a.yaml}\n";
    write_file(dir.path(), "flagsets/a.yaml", set);
    let root = dir.path().to_str().unwrap();
    let boot = format!("{root}/bootstrap.yaml");
    let ran = run(&[&boot, "--connection-folder", &format!("control={root}")]);
    assert!(
        ran.err.contains("connection \"spare\"") && !ran.err.contains("<name on line"),
        "{}",
        ran.err
    );
}

/// A JSON text has no lines, so no refused name has a place: two of them stay two connections.
#[test]
fn check_keeps_apart_two_refused_names_of_a_json_bootstrap_file() {
    let dir = tempfile::tempdir().unwrap();
    let text = r#"{"version": 2,
        "connections": {"a b": {"type": "file", "path": "."}, "c d": {"type": "file", "path": "."}},
        "flagSets": {"sources": [{"connection": "a b", "prefix": "one/"}, {"connection": "c d", "prefix": "two/"}]}}"#;
    write_file(dir.path(), "bootstrap.json", text);
    write_file(dir.path(), "a/one/first.yaml", "public: maybe\n");
    write_file(dir.path(), "c/two/second.yaml", "public: maybe\n");
    let root = dir.path().display().to_string();
    let ran = run(&[
        &format!("{root}/bootstrap.json"),
        "--connection-folder",
        &format!("a b={root}/a"),
        "--connection-folder",
        &format!("c d={root}/c"),
    ]);
    assert!(
        ran.err.contains("first.yaml") && ran.err.contains("second.yaml"),
        "{}",
        ran.err
    );
}

/// A bootstrap file in the JSON form has places too: an undeclared connection is told by its place and key path.
#[test]
fn check_tells_the_place_of_an_undeclared_connection_of_a_json_bootstrap_file() {
    let dir = tempfile::tempdir().unwrap();
    let text = r#"{"version": 2, "connections": {"control": {"type": "file", "path": "."}},
        "flagSets": {"sources": [{"connection": "control"}, {"connection": "nowhere", "prefix": "a/"}]}}"#;
    write_file(dir.path(), "bootstrap.json", text);
    let root = dir.path().display().to_string();
    let ran = run(&[&format!("{root}/bootstrap.json")]);
    let told = "\"<name on line 2 column 76>\" is not a connection of the file (flagSets.sources[1].connection, line 2)";
    assert!(ran.err.contains(told), "{}", ran.err);
}

/// A name told by its place says its own line only: the line of a faulty setting further down is still told.
#[test]
fn a_rule_below_a_refused_name_keeps_its_own_line() {
    let dir = tempfile::tempdir().unwrap();
    let text = "version: 2\nconnections:\n  control: {type: file, path: .}\n  \"a b\":\n    type: valkey\n    addresses: ['h:1']\n    db: -1\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n";
    write_file(dir.path(), "bootstrap.yaml", text);
    let root = dir.path().to_str().unwrap();
    let ran = run(&[&format!("{root}/bootstrap.yaml")]);
    let want =
        "connections.<name on line 4 column 3>.db: invalid value: expected at least 0 (line 7)";
    assert!(
        ran.err.lines().any(|line| line.ends_with(want)),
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

/// Of a refused file whose connections are not listed, one `=` alone says where a name ends: a repeat is told and ends
/// with code 2.
#[rstest]
#[case::no_yaml("version: 2\nconnections: 7\n  b: {type: file, path: .}\n", &["a b=x", "a b=y"], 2, true)]
#[case::cut_off("version: 2\nconnections:\n  b: {type: file, path: .}\nflagSets:\n  sources: [\n", &["a b=x", "a b=y"], 2, true)]
#[case::several_equals("version: 2\nconnections: 7\n  b: {type: file, path: .}\n", &["a=b=x", "a=c=y"], 1, false)]
#[case::two_names("version: 2\nconnections: 7\n  b: {type: file, path: .}\n", &["a b=x", "a c=y"], 1, false)]
fn a_repeated_folder_of_a_file_that_is_not_read(
    #[case] text: &str,
    #[case] folders: &[&str],
    #[case] code: i32,
    #[case] told: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "boot.yaml", text);
    let boot = dir.path().join("boot.yaml").display().to_string();
    let mut args = vec![boot.as_str()];
    for folder in folders {
        args.extend(["--connection-folder", folder]);
    }
    let ran = run(&args);
    let line = "--connection-folder is given twice for one connection";
    assert_eq!(
        (ran.code, ran.err.contains(line)),
        (Some(code), told),
        "{}",
        ran.err
    );
}
