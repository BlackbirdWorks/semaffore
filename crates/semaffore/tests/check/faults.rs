//! Every fault of every file by line and key, and the bound on the broken rules of one flag.

use super::BOOTSTRAP;
use super::FLAG;
use super::PUBLIC;
use super::files::tells;
use super::marker;
use super::one;
use super::run;
use super::set;
use semaffore_testhelpers::write_file;
use std::fmt::Write as _;

struct EveryFault {
    name: &'static str,
    files: Vec<(&'static str, String)>,
    code: i32,
    want: Vec<&'static str>,
}

fn every_fault_rows() -> Vec<EveryFault> {
    let marker = marker();
    let segments =
        |body: &str| format!("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n{body}");
    let with_segments = |body: &str| {
        vec![
            (
                "flagsets/a.yaml",
                format!(
                    "{}segments:\n  - key: segs.yaml\n",
                    set(PUBLIC, "flags/a.yaml")
                ),
            ),
            ("flags/a.yaml", FLAG.to_owned()),
            ("segs.yaml", segments(body)),
        ]
    };
    vec![
        EveryFault {
            name: "a wrong type in one flag hides no fault of another",
            files: one(
                "dec:\n  variations: {a: 1}\n  disable: [1]\nunknownvar:\n  variations: {a: 1}\n  defaultRule: {variation: zz}\nbadquery:\n  variations: {a: 1}\n  targeting:\n    - query: a eq\n      variation: a\n  defaultRule: {variation: a}\n",
            ),
            code: 1,
            want: vec![
                "error: flags/a.yaml: dec.disable: decode error at line 3 (named by flagsets/a.yaml)",
                "error: flags/a.yaml: line 10: badquery.targeting[0]: invalid query (named by flagsets/a.yaml)",
                "error: flags/a.yaml: line 1: dec.defaultRule: missing default rule (named by flagsets/a.yaml)",
                "error: flags/a.yaml: line 6: unknownvar.defaultRule: invalid variation: it does not exist (named by flagsets/a.yaml)",
            ],
        },
        EveryFault {
            name: "a refused variation value hides no fault of another flag",
            files: one(
                "stamp:\n  variations: {a: 2030-01-01, b: x}\n  defaultRule: {variation: a}\nnodefault:\n  variations: {a: 1}\n",
            ),
            code: 1,
            want: vec![
                "error: flags/a.yaml: line 4: nodefault.defaultRule: missing default rule (named by flagsets/a.yaml)",
                "error: flags/a.yaml: stamp.variations.a: invalid-value at line 2 (named by flagsets/a.yaml)",
            ],
        },
        EveryFault {
            name: "a decode fault hides no broken rule of a segments file",
            files: with_segments(
                "  - {name: a, members: text}\n  - {name: BadName, members: [u]}\n  - {name: c, connection: main, mode: sometimes}\n  - name: D\n    members:\n      - u\n      - u\n    lru: 7\n",
            ),
            code: 1,
            want: vec![
                "error: segs.yaml: line 10: segments[3].members[1]: is a duplicate of an earlier member (named by flagsets/a.yaml)",
                "error: segs.yaml: line 11: segments[3].lru: is for a dynamic segment: a static segment has members (named by flagsets/a.yaml)",
                "error: segs.yaml: line 5: segments[1].name: not 1 to 64 characters of a-z, 0-9, _ and - (named by flagsets/a.yaml)",
                "error: segs.yaml: line 6: segments[2].connection: the connection cannot serve this definition",
                "error: segs.yaml: line 7: segments[3].name: not 1 to 64 characters of a-z, 0-9, _ and - (named by flagsets/a.yaml)",
                "error: segs.yaml: segments[0].members: decode error at line 4 (named by flagsets/a.yaml)",
                "error: segs.yaml: segments[2].mode: decode error at line 6 (named by flagsets/a.yaml)",
                "error: segs.yaml: segments[3].lru: decode error at line 11 (named by flagsets/a.yaml)",
            ],
        },
        EveryFault {
            name: "a flag set file with several wrong fields, and the files it names",
            files: vec![
                (
                    "flagsets/a.yaml",
                    format!(
                        "apiKeys: {marker}\npublic: [{marker}]\ncolour: red\nflags:\n  - key: flags/a.yaml\n  - key: [1]\n  - prefix: more\nsegments:\n  - key: segs.yaml\n"
                    ),
                ),
                ("flags/a.yaml", "f:\n  variations: {a: 1}\n".to_owned()),
                ("more/notes.txt", "not a flag file".to_owned()),
                ("segs.yaml", segments("  - {name: Beta, members: [u]}\n")),
            ],
            code: 1,
            want: vec![
                "error: control/flagsets/a.yaml: yaml: apiKeys: wrong type at line 1 column 10",
                "error: control/flagsets/a.yaml: yaml: flags[1].key: invalid value, expected a string at line 6 column 10",
                "error: control/flagsets/a.yaml: yaml: public: wrong type at line 2 column 9",
                "error: control/flagsets/a.yaml: yaml: unknown field `<name on line 3 column 1>`, expected one of `name`, `apiKeys`, `public`, `flags`, `segments` at line 3 column 1",
                "error: flags/a.yaml: line 1: f.defaultRule: missing default rule (named by flagsets/a.yaml)",
                "error: segs.yaml: line 4: segments[0].name: not 1 to 64 characters of a-z, 0-9, _ and - (named by flagsets/a.yaml)",
            ],
        },
        EveryFault {
            name: "a definition of a connection that is not there",
            files: with_segments("  - {name: beta, connection: typo, mode: lookup}\n"),
            code: 1,
            want: vec![
                "error: a: dynamic segment definitions rejected: the connections cannot serve them, the others are applied (rejected: 1)",
                "error: segs.yaml: line 4: segments[0].connection: the connection cannot serve this definition",
            ],
        },
    ]
}

/// The files that a refused flag set file names, each told as a load would tell it.
fn refused_set_rows() -> Vec<EveryFault> {
    vec![
        EveryFault {
            name: "a refused flag set file hides no refused value of a file it names",
            files: vec![
                (
                    "flagsets/a.yaml",
                    "public: true\ncolour: red\nflags:\n  - key: flags/a.yaml\n  - key: gone.yaml\n"
                        .to_owned(),
                ),
                (
                    "flags/a.yaml",
                    "one:\n  variations: {a: 2030-01-01, b: x}\n  defaultRule: {variation: a}\ntwo:\n  variations: {a: 2030-01-01}\n  defaultRule: {variation: a}\nsound:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"
                        .to_owned(),
                ),
            ],
            code: 1,
            want: vec![
                "error: control/flagsets/a.yaml: yaml: unknown field `<name on line 2 column 1>`, expected one of `name`, `apiKeys`, `public`, `flags`, `segments` at line 2 column 1",
                "error: flags/a.yaml: one.variations.a: invalid-value at line 2 (named by flagsets/a.yaml)",
                "error: flags/a.yaml: two.variations.a: invalid-value at line 5 (named by flagsets/a.yaml)",
                "error: gone.yaml: cannot be read: the object does not exist (named by flagsets/a.yaml)",
            ],
        },
    ]
}

/// Each row: the files, and every line the check writes for them, sorted.
#[test]
fn check_tells_every_fault_of_every_file_by_line_and_key() {
    let marker = marker();
    for row in every_fault_rows().into_iter().chain(refused_set_rows()) {
        let dir = tempfile::tempdir().unwrap();
        for (name, text) in &row.files {
            write_file(dir.path(), name, text);
        }
        write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
        let root = dir.path().to_str().unwrap();
        let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
        let mut told: Vec<&str> = ran
            .err
            .lines()
            .filter(|line| !line.contains("not checked:"))
            .collect();
        told.sort_unstable();
        assert_eq!(told, row.want, "{}", row.name);
        assert_eq!(ran.code, Some(row.code), "{}", row.name);
        assert!(!ran.err.contains(&marker), "{}: the marker", row.name);
    }
}

/// Broken rules of one flag are cut as its decode faults are, and a line says so; the next flag is told still.
#[test]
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
#[test]
fn check_counts_the_broken_rules_it_does_not_keep() {
    let mut flags = String::from(
        "f:\n  variations: {a: true}\n  defaultRule: {variation: a}\n  scheduledRollout:\n",
    );
    for step in 0..2000 {
        let (day, hour) = (step / 24 + 1, step % 24);
        let (month, day) = ((day - 1) / 28 + 1, (day - 1) % 28 + 1);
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

#[test]
fn check_of_the_bootstrap_file_and_the_arguments() {
    struct Row {
        name: &'static str,
        bootstrap: String,
        code: i32,
        err: &'static str,
    }
    let marker = marker();
    let rows = [
        Row {
            name: "valid, with secret references that are not set",
            bootstrap: "version: 2\nconnections:\n  one: {type: s3, bucket: b, region: eu-west-1, credentials: {type: static, accessKeyId: {fromEnv: NOT_SET}, secretAccessKey: {fromEnv: NOT_SET_EITHER}}}\nflagSets:\n  sources:\n    - {connection: one, prefix: flagsets/}\n".to_owned(),
            code: 0,
            err: "",
        },
        Row {
            name: "a value that does not fit is not shown",
            bootstrap: format!("version: {marker}\n"),
            code: 1,
            err: "bootstrap file: yaml: version: expected an integer at line 1",
        },
        Row {
            name: "an endpoint with user information is not shown",
            bootstrap: format!("version: 2\nconnections:\n  one: {{type: s3, bucket: b, region: r, endpoint: \"http://u:{marker}@localhost:1\"}}\nflagSets:\n  sources:\n    - {{connection: one, prefix: flagsets/}}\n"),
            code: 1,
            err: "connections.one",
        },
        Row {
            name: "an S3 bucket is not read",
            bootstrap: "version: 2\nconnections:\n  one: {type: s3, bucket: b, region: r}\nflagSets:\n  sources:\n    - {connection: one, prefix: flagsets/}\n".to_owned(),
            code: 0,
            err: "not checked: connections.one: the bucket is not read and no credentials are looked up",
        },
        Row {
            name: "a size that is not one, of a key that is not applied",
            bootstrap: "version: 2\nconnections:\n  one: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: one, prefix: flagsets/}\nserver:\n  collector: {maxInFlightSize: banana}\n".to_owned(),
            code: 1,
            err: "server.collector.maxInFlightSize: invalid size",
        },
        Row {
            name: "a file connection with no path",
            bootstrap: "version: 2\nconnections:\n  one: {type: file}\nflagSets:\n  sources:\n    - {connection: one, prefix: flagsets/}\n".to_owned(),
            code: 1,
            err: "one",
        },
    ];
    for row in rows {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "bootstrap.yaml", &row.bootstrap);
        let ran = run(&[dir.path().join("bootstrap.yaml").to_str().unwrap()]);
        assert_eq!(ran.code, Some(row.code), "{}: {}", row.name, ran.err);
        assert!(ran.err.contains(row.err), "{}: {}", row.name, ran.err);
        assert!(!ran.err.contains(&marker), "{}: {}", row.name, ran.err);
    }
    assert_eq!(run(&[]).code, Some(2), "no bootstrap file named");
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    let file = dir.path().join("bootstrap.yaml");
    let missing = dir.path().join("none");
    let ran = run(&[file.to_str().unwrap(), missing.to_str().unwrap()]);
    assert_eq!(ran.code, Some(1), "a folder that is not there: {}", ran.err);
}
