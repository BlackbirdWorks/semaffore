//! Each fault class of each file kind, and several faults at once.

use super::BOOTSTRAP;
use super::FLAG;
use super::PUBLIC;
use super::marker;
use super::one;
use super::run;
use super::set;
use semaffore_testhelpers::write_file;

/// One row of the matrix: a kind of file with faults of several classes, and everything a check tells of it.
pub struct Matrix {
    /// The name of the row.
    pub name: &'static str,
    /// Each file written, by name, with its text.
    pub files: Vec<(&'static str, String)>,
    want: &'static [&'static str],
}

/// The faults of a bootstrap file, one in each row.
#[must_use]
pub fn bootstrap_matrix(marker: &str) -> Vec<Matrix> {
    let file = |text: String| vec![("bootstrap.yaml", text)];
    vec![
        Matrix {
            name: "bootstrap file: values that do not decode",
            files: file(format!(
                "version: 2\ncolour: {marker}\nconnections:\n  control: {{type: file, path: .}}\nflagSets:\n  jitter: {marker}\n  maxObjects: [{marker}]\n  sources:\n    - {{connection: control, prefix: flagsets/}}\nversion: 3\n"
            )),
            want: &[
                "error: bootstrap.yaml: bootstrap file: version: the key is written twice at line 10",
                "error: bootstrap.yaml: bootstrap file: yaml: flagSets.jitter: invalid value, expected f64 at line 6 column 11",
                "error: bootstrap.yaml: bootstrap file: yaml: flagSets.maxObjects: expected an integer at line 7 column 15",
                "error: bootstrap.yaml: bootstrap file: yaml: unknown field `<name on line 2 column 1>`, expected one of `connections`, `exporters`, `cacheDir`, `startTimeout`, `flags`, `flagSets`, `segments`, `server`, `observability`, `evaluation`, `auth`, `notifiers`, `version` at line 2 column 1",
                "warning: bootstrap: no flag set file was found under flagSets.sources",
            ],
        },
        Matrix {
            name: "bootstrap file: broken rules",
            files: file(format!(
                "version: 1\nconnections:\n  control: {{type: file, path: .}}\nflagSets:\n  jitter: 7\n  sources:\n    - {{connection: nowhere, prefix: flagsets/}}\n    - {{connection: control, prefix: /x}}\nauth:\n  adminKeys: ['', {marker}]\n"
            )),
            want: &[
                "error: bootstrap.yaml: auth.adminKeys[0]: an admin key is not empty (line 10)",
                "error: bootstrap.yaml: bootstrap file: version: version 2 required (line 1)",
                "error: bootstrap.yaml: connection: \"<name on line 7 column 20>\" is not a connection of the file (flagSets.sources[0].connection, line 7)",
                "error: bootstrap.yaml: flagSets.jitter: expected a number from 0 up to, not including, 1 (line 5)",
                "error: bootstrap.yaml: flagSets.sources[1].prefix: expected a key prefix without a leading slash and without .. (line 8)",
            ],
        },
        Matrix {
            name: "bootstrap file: a missing field beside a refused value",
            files: file(format!(
                "version: 2\nconnections:\n  control: {{type: file, path: .}}\nflagSets:\n  jitter: {marker}\nflags:\n  sources:\n    - {{key: a.yaml}}\n    - {{connection: control, key: b.yaml, colour: {marker}}}\n    - {{key: c.yaml}}\n"
            )),
            want: &[
                "error: b.yaml: the object does not exist",
                "error: bootstrap.yaml: bootstrap file: yaml: flagSets.jitter: invalid value, expected f64 at line 5 column 11",
                "error: bootstrap.yaml: bootstrap file: yaml: flags.sources[0]: missing field `connection` at line 8 column 7",
                "error: bootstrap.yaml: bootstrap file: yaml: flags.sources[1]: unknown field `<name on line 9 column 42>`, expected one of `connection`, `key`, `prefix` at line 9 column 42",
                "error: bootstrap.yaml: bootstrap file: yaml: flags.sources[2]: missing field `connection` at line 10 column 7",
            ],
        },
    ]
}

fn set_file_matrix(marker: &str) -> Vec<Matrix> {
    let flags = |body: &str| body.to_owned();
    vec![
        Matrix {
            name: "flag set file: broken rules and the files it names",
            files: vec![
                (
                    "flagsets/b.yaml",
                    format!(
                        "name: Bad Name\napiKeys: [{marker}, {marker}]\npublic: true\nflags:\n  - key: bad.yaml\n  - key: none.yaml\n  - {{key: a.yaml, prefix: b}}\n  - {{connection: nowhere, key: c.yaml}}\n  - key: /abs.yaml\nsegments:\n  - {{}}\n"
                    ),
                ),
                ("bad.yaml", flags("f:\n  variations: {a: 1}\n")),
            ],
            want: &[
                "error: bad.yaml: line 1: f.defaultRule: missing default rule (named by flagsets/b.yaml)",
                "error: control/flagsets/b.yaml: line 11: segments[0]: each entry sets exactly one of key and prefix",
                "error: control/flagsets/b.yaml: line 1: name: the flag set name \"<name on line 1 column 7>\" does not match ^[a-z][a-z0-9-]{0,62}$",
                "error: control/flagsets/b.yaml: line 2: apiKeys[1]: documents[0].flagSets[0].apiKeys[1]: duplicate of documents[0].flagSets[0].apiKeys[0]",
                "error: control/flagsets/b.yaml: line 3: public: public: true cannot be combined with apiKeys",
                "error: control/flagsets/b.yaml: line 7: flags[2]: each entry sets exactly one of key and prefix",
                "error: control/flagsets/b.yaml: line 8: flags[3].connection: connection \"<name on line 8 column 18>\" is not one that holds files",
                "error: control/flagsets/b.yaml: line 9: flags[4]: a key or prefix must not start with a slash",
                "error: none.yaml: cannot be read: the object does not exist (named by flagsets/b.yaml)",
            ],
        },
        Matrix {
            name: "flag set file: a value that does not decode, broken rules and unrelated files",
            files: vec![
                (
                    "flagsets/b.yaml",
                    format!(
                        "name: Bad\npublic: maybe\ncolour: {marker}\nflags:\n  - {{connection: control}}\n  - {{}}\n  - {{connection: nowhere, key: c.yaml}}\n"
                    ),
                ),
                ("deploy/values.yaml", format!("image: {marker}\n")),
            ],
            want: &[
                "error: control/flagsets/b.yaml: line 1: name: the flag set name \"<name on line 1 column 7>\" does not match ^[a-z][a-z0-9-]{0,62}$",
                "error: control/flagsets/b.yaml: line 5: flags[0]: each entry sets exactly one of key and prefix",
                "error: control/flagsets/b.yaml: line 6: flags[1]: each entry sets exactly one of key and prefix",
                "error: control/flagsets/b.yaml: line 7: flags[2].connection: connection \"<name on line 7 column 18>\" is not one that holds files",
                "error: control/flagsets/b.yaml: yaml: public: wrong type at line 2 column 9",
                "error: control/flagsets/b.yaml: yaml: unknown field `<name on line 3 column 1>`, expected one of `name`, `apiKeys`, `public`, `flags`, `segments` at line 3 column 1",
            ],
        },
        Matrix {
            name: "flag set file: unknown keys hide no rule",
            files: vec![(
                "flagsets/b.yaml",
                format!("colour: {marker}\nshape: 1\nflags: []\n"),
            )],
            want: &[
                "error: control/flagsets/b.yaml: apiKeys: flag set has no API keys (add apiKeys or set public: true)",
                "error: control/flagsets/b.yaml: line 3: flags: needs at least one source",
                "error: control/flagsets/b.yaml: yaml: unknown field `<name on line 1 column 1>`, expected one of `name`, `apiKeys`, `public`, `flags`, `segments` at line 1 column 1",
                "error: control/flagsets/b.yaml: yaml: unknown field `<name on line 2 column 1>`, expected one of `name`, `apiKeys`, `public`, `flags`, `segments` at line 2 column 1",
            ],
        },
        Matrix {
            name: "flag set file: a name that another file has, and its own files",
            files: vec![
                ("flagsets/a.yaml", "name: same\npublic: true\n".to_owned()),
                (
                    "flagsets/b.yaml",
                    "name: same\npublic: true\nflags:\n  - key: bad.yaml\n  - key: none.yaml\n"
                        .to_owned(),
                ),
                ("bad.yaml", flags("f:\n  variations: {a: 1}\n")),
            ],
            want: &[
                "error: bad.yaml: line 1: f.defaultRule: missing default rule (named by flagsets/b.yaml)",
                "error: control/flagsets/a.yaml: flag set: flagspec: invalid document: documents[0].flagSets[0].sources: needs at least one source",
                "error: control/flagsets/a.yaml: flags: needs at least one source",
                "error: control/flagsets/b.yaml: line 1: name: the flag set name \"same\" is claimed by control/flagsets/a.yaml, which comes first by its object key",
                "error: none.yaml: cannot be read: the object does not exist (named by flagsets/b.yaml)",
            ],
        },
    ]
}

fn document_matrix(marker: &str) -> Vec<Matrix> {
    let header = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n";
    let with = |flags: String, segments: String| {
        vec![
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: segs.yaml\n"
                    .to_owned(),
            ),
            ("flags/a.yaml", flags),
            ("segs.yaml", segments),
        ]
    };
    vec![
        Matrix {
            name: "flag file: a repeated flag, broken rules, a refused value and unknown keys",
            files: with(
                format!(
                    "one:\n  variations: {{a: {marker}}}\ntwo:\n  variations: {{a: 1}}\n  disable: {marker}\n  extra: {marker}\n  defaultRule: {{variation: a}}\nthree:\n  variations: {{a: 2030-01-01}}\n  defaultRule: {{variation: a}}\none:\n  variations: {{a: 1}}\n"
                ),
                format!("{header}  - {{name: s, members: [u]}}\n"),
            ),
            want: &[
                "error: flags/a.yaml: line 1: one.defaultRule: missing default rule (named by flagsets/a.yaml)",
                "error: flags/a.yaml: one: the key is written twice at line 11 (named by flagsets/a.yaml)",
                "error: flags/a.yaml: three.variations.a: invalid-value at line 9 (named by flagsets/a.yaml)",
                "error: flags/a.yaml: two.disable: decode error at line 5 (named by flagsets/a.yaml)",
                "warning: flags/a.yaml: unknown key two.<name on line 6 column 3> is ignored",
            ],
        },
        Matrix {
            name: "flag file: an alias that names no anchor, beside faults of the segments file",
            files: with(
                format!("f:\n  variations: {{a: {marker}}}\n  defaultRule: *none\n"),
                format!(
                    "{header}  - {{name: B, members: [{marker}]}}\n  - {{name: c, connection: nowhere}}\n"
                ),
            ),
            want: &[
                "error: flags/a.yaml: line 3: variations: an alias names no anchor (named by flagsets/a.yaml)",
                "error: segs.yaml: line 4: segments[0].name: not 1 to 64 characters of a-z, 0-9, _ and - (named by flagsets/a.yaml)",
                "error: segs.yaml: line 5: segments[1].connection: the connection cannot serve this definition",
            ],
        },
        Matrix {
            name: "segments file: header, decode, rule, repeated key, unknown key and connection",
            files: with(
                FLAG.to_owned(),
                format!(
                    "apiVersion: semaphore/v9\nkind: Segments\nsegments:\n  - {{name: B, memberz: {marker}, members: [{marker}]}}\n  - {{name: c, members: {marker}}}\n  - name: ghost\n    connection: nowhere\n    connection: {marker}\n  - {{members: [{marker}]}}\n"
                ),
            ),
            want: &[
                "error: segs.yaml: line 1: apiVersion: unsupported apiVersion (named by flagsets/a.yaml)",
                "error: segs.yaml: line 4: segments[0].name: not 1 to 64 characters of a-z, 0-9, _ and - (named by flagsets/a.yaml)",
                "error: segs.yaml: line 7: segments[2].connection: the connection cannot serve this definition",
                "error: segs.yaml: line 9: segments[3].name: not 1 to 64 characters of a-z, 0-9, _ and - (named by flagsets/a.yaml)",
                "error: segs.yaml: segments[1].members: decode error at line 5 (named by flagsets/a.yaml)",
                "error: segs.yaml: segments[2].connection: the key is written twice at line 8 (named by flagsets/a.yaml)",
                "warning: segs.yaml: unknown key segments[0].<name on line 4 column 15> is ignored",
            ],
        },
        Matrix {
            name: "definitions of an unknown connection beside a broken rule and a broken flag file",
            files: with(
                format!("f:\n  variations: {{a: {marker}}}\n"),
                format!(
                    "{header}  - {{name: ghost, connection: nowhere}}\n  - {{name: BadName, members: [{marker}]}}\n  - {{name: gone, connection: elsewhere}}\n"
                ),
            ),
            want: &[
                "error: flags/a.yaml: line 1: f.defaultRule: missing default rule (named by flagsets/a.yaml)",
                "error: segs.yaml: line 4: segments[0].connection: the connection cannot serve this definition",
                "error: segs.yaml: line 5: segments[1].name: not 1 to 64 characters of a-z, 0-9, _ and - (named by flagsets/a.yaml)",
                "error: segs.yaml: line 6: segments[2].connection: the connection cannot serve this definition",
            ],
        },
        Matrix {
            name: "flags block of the bootstrap file: rejected definitions beside a broken flag file",
            files: vec![
                (
                    "bootstrap.yaml",
                    "version: 2\nconnections:\n  control: {type: file, path: .}\nflags:\n  sources:\n    - {connection: control, key: flags/a.yaml}\n  segments:\n    - {connection: control, key: segs.yaml}\n"
                        .to_owned(),
                ),
                ("flags/a.yaml", format!("f:\n  variations: {{a: {marker}}}\n")),
                (
                    "segs.yaml",
                    format!(
                        "{header}  - {{name: ghost, connection: nowhere}}\n  - {{name: ok, members: [{marker}], extra: 1}}\n"
                    ),
                ),
            ],
            want: &[
                "error: flags/a.yaml: line 1: f.defaultRule: missing default rule",
                "error: segs.yaml: line 4: segments[0].connection: the connection cannot serve this definition",
                "warning: segs.yaml: unknown key segments[1].<name on line 5 column 44> is ignored",
            ],
        },
    ]
}

#[test]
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
    let mut want: Vec<String> = (0..20)
        .map(|at| {
            let line = at + 3;
            format!("error: control/flagsets/a.yaml: line {line}: flags[{at}]: each entry sets exactly one of key and prefix")
        })
        .collect();
    want.push("error: control/flagsets/a.yaml: 5 more broken rules are not told".to_owned());
    want.sort_unstable();
    assert_eq!(told, want);
}

/// The proof of "every problem of every file, with line and key path": each row holds faults of several classes, and
/// its whole output is compared.
#[test]
fn check_tells_every_fault_class_of_every_file_kind() {
    let marker = marker();
    let rows = bootstrap_matrix(&marker)
        .into_iter()
        .chain(set_file_matrix(&marker))
        .chain(document_matrix(&marker));
    let mut wrong = Vec::new();
    for row in rows {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
        for (name, text) in &row.files {
            write_file(dir.path(), name, text);
        }
        let root = dir.path().to_str().unwrap();
        let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
        assert_eq!(ran.code, Some(1), "{}: {}", row.name, ran.err);
        assert!(!ran.err.contains(&marker), "{}: {}", row.name, ran.err);
        let told = ran.err.replace(&format!("{root}/"), "");
        let mut told: Vec<&str> = told.lines().collect();
        told.sort_unstable();
        let mut want = row.want.to_vec();
        want.sort_unstable();
        if told != want {
            wrong.push(format!("== {}\n{}", row.name, told.join("\n")));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Several faults written at once.
pub struct Together {
    /// The name of the row.
    pub name: &'static str,
    /// Each file written, by name, with its text.
    pub files: Vec<(&'static str, String)>,
    // each is a part of one line of standard error
    told: &'static [&'static str],
    untold: &'static [&'static str],
}

/// The rows with several faults at once.
#[must_use]
pub fn together_cases(marker: &str) -> Vec<Together> {
    let boot = |text: String| vec![("bootstrap.yaml", text)];
    vec![
        Together {
            name: "bootstrap: names, connection types, declared checks, rules and wiring",
            files: boot(
                "version: 2\nconnections:\n  control: {type: file, path: .}\n  Bad_Name: {type: file, path: .}\n  dyn: {type: dynamodb, table: t, region: r}\n  kin: {type: kinesis}\n  vk: {type: valkey, sentinel: {masterName: m}, addresses: [nohost]}\n  bucket: {type: s3, region: r, bucket: b, caBundleFile: /x, client: {retryMode: legacy}}\n  other: {type: valkey, addresses: ['h:1'], tls: {enable: true, serverName: s}}\nflagSets:\n  jitter: 7\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {connection: dyn, prefix: d/}\n    - {connection: kin, prefix: k/}\n"
                    .to_owned(),
            ),
            told: &[
                "connections.<name on line 4 column 3>: name does not match",
                "connections.dyn.type: dynamodb",
                "connections.kin.type: kinesis",
                "connections.vk.sentinel",
                "connections.vk.addresses[0]",
                "flagSets.jitter: expected",
                "caBundleFile",
                "retryMode",
                "tls.serverName",
            ],
            untold: &[],
        },
        Together {
            name: "bootstrap: missing fields and broken rules beside values that do not decode",
            files: boot(format!(
                "connections:\n  control: {{type: file, path: .}}\n  b: {{type: s3, bucket: x, endpoint: 'ftp://x'}}\nflags:\n  sources:\n    - {{key: a.yaml}}\n    - {{connection: nowhere, key: a.yaml}}\nflagSets:\n  jitter: 7\n  pollInterval: {marker}\n"
            )),
            told: &[
                "missing field `version`",
                "missing field `region`",
                "flags.sources[0]: missing field `connection`",
                "pollInterval",
                "flagSets.jitter: expected",
                "connections.b.endpoint",
                "\"<name on line 7 column 20>\" is not a connection",
            ],
            untold: &["unwritten", "version 2 required", "connections.b.region"],
        },
    ]
}

fn together_file_cases(marker: &str) -> Vec<Together> {
    let ignored: Vec<String> = (10..32)
        .map(|at| format!("  zz{at}: {{x: 1, x: 2}}\n"))
        .collect();
    let ignored = ignored.concat();
    vec![
        Together {
            name: "flag file: a fault of one variation or share hides no other",
            files: one(
                "h:\n  variations: {a: 1, b: x, c: ~}\n  defaultRule: {name: d, percentage: {zz: -1}}\n",
            ),
            told: &[
                "h.variations",
                "nil value for variation c",
                "negative, not finite or above 100",
                "a variation does not exist",
            ],
            untold: &["Valid"],
        },
        Together {
            name: "flag file: a flag with a value that does not decode is judged by the other rules",
            files: one(&format!(
                "f:\n  variations: {{a: 1, b: 2}}\n  disable: {marker}\n  targeting:\n    - 7\n    - {{query: 'a eq 1', variation: zz}}\ng:\n  variations: 7\n  targeting:\n    - {{variation: a}}\nh:\n  variations: {{a: 1, b: 2030-01-01}}\n  defaultRule: {{variation: b}}\ni:\n  variations: {{a: 1}}\n  defaultRule: {{variation: {{}}}}\n"
            )),
            told: &[
                "f.disable: decode error",
                "f.defaultRule: missing default rule",
                "line 6: f.targeting[1]: invalid variation: it does not exist",
                "g.variations: decode error",
                "g.targeting[0]: each targeting should have a query",
                "g.defaultRule: missing default rule",
                "h.variations.b: invalid-value",
            ],
            untold: &[
                "no variation available",
                "h.defaultRule",
                "i.defaultRule: impossible",
            ],
        },
        Together {
            name: "the flag files are checked beside a broken rule of the bootstrap file",
            files: vec![
                (
                    "bootstrap.yaml",
                    BOOTSTRAP.replace("flagSets:\n", "flagSets:\n  jitter: 7\n"),
                ),
                ("flagsets/a.yaml", set(PUBLIC, "flags/a.yaml")),
                ("flags/a.yaml", "f:\n  variations: {a: 1}\n".to_owned()),
            ],
            told: &[
                "flagSets.jitter: expected",
                "f.defaultRule: missing default rule",
            ],
            untold: &["Valid"],
        },
        Together {
            name: "set file: refused key entries hide no key setting",
            files: vec![(
                "flagsets/a.yaml",
                format!("apiKeys: [{marker}, 5, ' ', {marker}, [1]]\npublic: true\n"),
            )],
            told: &[
                "apiKeys entries must be strings",
                "apiKeys[4]: apiKeys entries must be strings",
                "apiKeys[2]: apiKeys must not contain an empty key",
                "apiKeys[3]: documents[0]",
                "public: true cannot be combined with apiKeys",
            ],
            untold: &["flag set has no API keys"],
        },
        Together {
            name: "set file: a refused public hides no key setting",
            files: vec![(
                "flagsets/a.yaml",
                "public: maybe\napiKeys: [' ']\n".to_owned(),
            )],
            told: &[
                "public: wrong type",
                "apiKeys[0]: apiKeys must not contain an empty key",
            ],
            untold: &["cannot be combined", "flag set has no API keys"],
        },
        Together {
            name: "flag file: nothing below any unknown key is judged",
            files: one(&format!("{FLAG}{ignored}g:\n  disable: [1]\n")),
            told: &[
                "unknown key f.<name on line 23 column 3> is ignored",
                "2 more unknown keys are not told",
            ],
            untold: &["written twice", "unknown key f.<name on line 24 "],
        },
    ]
}

#[test]
fn check_tells_every_fault_at_once() {
    let marker = marker();
    let mut wrong = Vec::new();
    let rows = together_cases(&marker)
        .into_iter()
        .chain(together_file_cases(&marker));
    for row in rows {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
        for (name, text) in &row.files {
            write_file(dir.path(), name, text);
        }
        let root = dir.path().to_str().unwrap();
        let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
        assert!(!ran.err.contains(&marker), "{}: {}", row.name, ran.err);
        let missed: Vec<&str> = row
            .told
            .iter()
            .filter(|part| !ran.err.contains(**part))
            .copied()
            .collect();
        let extra: Vec<&str> = row
            .untold
            .iter()
            .filter(|part| ran.err.contains(**part))
            .copied()
            .collect();
        if !missed.is_empty() || !extra.is_empty() || ran.code == Some(2) {
            wrong.push(format!(
                "== {}\nmissed {missed:?}\nextra {extra:?}\n{}",
                row.name, ran.err
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
