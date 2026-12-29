//! Every fault of the bootstrap file beside every other.

use super::BOOTSTRAP;
use super::marker;
use super::matrix::bootstrap_matrix;
use super::matrix::together_cases;
use super::run;
use semaffore_config::Bootstrap;
use semaffore_config::Flags;
use semaffore_config::Overrides;
use semaffore_config::SegmentsDocument;
use semaffore_config::SetFile;
use semaffore_testhelpers::write_file;

struct Whole {
    name: &'static str,
    // `MARKER` in a text stands for the value that no line may hold
    files: &'static [(&'static str, &'static str)],
    want: &'static [&'static str],
}

/// Each file has several faults that once hid each other: all of the output is compared, so a fault that is not told,
/// and a line that no fault gives, both fail the row.
#[test]
fn check_tells_every_fault_beside_every_other() {
    let marker = marker();
    let wrong: Vec<String> = std::thread::scope(|scope| {
        let mut rows = Vec::new();
        for row in WHOLE_CASES {
            let marker = &marker;
            rows.push(scope.spawn(move || wrong_of(row, marker)));
        }
        rows.into_iter()
            .filter_map(|row| row.join().unwrap())
            .collect()
    });
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The output of a row that is not the one it wants.
fn wrong_of(row: &Whole, marker: &str) -> Option<String> {
    let dir = tempfile::tempdir().unwrap();
    write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
    for (name, text) in row.files {
        write_file(dir.path(), name, &text.replace("MARKER", marker));
    }
    let root = dir.path().to_string_lossy();
    let ran = run(&[&format!("{root}/bootstrap.yaml"), &root]);
    assert_eq!(ran.code, Some(1), "{}: {}", row.name, ran.err);
    assert!(
        !ran.err.contains(marker),
        "{}: a marker is printed",
        row.name
    );
    let told = ran.err.replace(&format!("{root}/"), "");
    let mut told: Vec<&str> = told.lines().collect();
    told.sort_unstable();
    let mut want = row.want.to_vec();
    want.sort_unstable();
    (told != want).then(|| format!("== {}\n{}", row.name, told.join("\n")))
}

/// What the load of one file stops at, in its own words; `None` for a file it reads.
fn load_fault(name: &str, text: &str) -> Option<String> {
    if name == "bootstrap.yaml" {
        let refused = Bootstrap::from_yaml_with(text, &Overrides::default()).err();
        return refused.map(|refused| refused.to_string());
    }
    if name.starts_with("flagsets/") {
        return SetFile::from_yaml(text)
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
#[test]
fn check_tells_the_fault_the_start_stops_at() {
    let marker = marker();
    let mut wrong = Vec::new();
    let whole = WHOLE_CASES.iter().map(|row| {
        let files = row.files.iter();
        let files = files.map(|(name, text)| (*name, text.replace("MARKER", &marker)));
        (row.name, files.collect::<Vec<_>>())
    });
    let matrix = bootstrap_matrix(&marker)
        .into_iter()
        .map(|row| (row.name, row.files));
    let together = together_cases(&marker)
        .into_iter()
        .map(|row| (row.name, row.files));
    for (name, files) in whole.chain(matrix).chain(together) {
        let dir = tempfile::tempdir().unwrap();
        write_file(dir.path(), "bootstrap.yaml", BOOTSTRAP);
        for (file, text) in &files {
            write_file(dir.path(), file, text);
        }
        let root = dir.path().to_str().unwrap();
        let ran = run(&[&format!("{root}/bootstrap.yaml"), root]);
        for (file, text) in &files {
            let Some(first) = load_fault(file, text) else {
                continue;
            };
            // a file that nothing names is not read by either
            let read = *file == "bootstrap.yaml" || ran.err.contains(file);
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
                wrong.push(format!(
                    "== {name}: {file}: the load says {first}\n{}",
                    ran.err
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const WHOLE_CASES: &[Whole] = &[
    Whole {
        name: "the positional folder is no connection's when an entry of connections is not read",
        files: &[
            (
                "bootstrap.yaml",
                "version: 2\nconnections:\n  a: {type: [1], path: .}\n  b: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: a, prefix: flagsets/}\n    - {connection: b, prefix: other/}\n",
            ),
            (
                "other/b.yaml",
                "public: true\nflags:\n  - key: missing.yaml\n",
            ),
        ],
        want: &[
            "error: bootstrap.yaml: bootstrap file: yaml: connections.a.type: invalid value, expected variant identifier at line 3 column 13",
            "warning: bootstrap.yaml: not checked: connections.a: it is not read, so nothing that goes through it is checked",
            "warning: bootstrap.yaml: not checked: flagSets.sources[0]: the files it names are not read, for its connection is not read",
            "warning: bootstrap.yaml: not checked: the files of the folder: not every entry of connections is read; give each flag connection its folder with --connection-folder NAME=FOLDER",
        ],
    },
    Whole {
        name: "a refused mode below a merge key of a segment definition",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - &b {name: a, connection: control, mode: sometimes, layout: keys}\n  - {<<: *b, name: c}\n  - {<<: [*b], name: d}\n",
            ),
        ],
        want: &[
            "error: flags/s.yaml: line 4: segments[0].connection: the connection cannot serve this definition",
            "error: flags/s.yaml: line 4: segments[1].connection: the connection cannot serve this definition",
            "error: flags/s.yaml: line 4: segments[2].connection: the connection cannot serve this definition",
            "error: flags/s.yaml: segments[0].mode: decode error at line 4 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[1].mode: decode error at line 4 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[2].mode: decode error at line 4 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a refused connection below a merge key of a set file entry",
        files: &[(
            "flagsets/a.yaml",
            "public: true\nflags:\n  - &d {connection: [x], key: a.yaml}\n  - {<<: *d, key: b.yaml}\n  - {<<: [*d], key: c.yaml}\n",
        )],
        want: &[
            "error: control/flagsets/a.yaml: yaml: flags[0].connection: invalid value, expected a string at line 3 column 21",
            "warning: control/flagsets/a.yaml: not checked: flags[0]: the files it names are not read, for its connection is not read",
            "warning: control/flagsets/a.yaml: not checked: flags[1]: the files it names are not read, for its connection is not read",
            "warning: control/flagsets/a.yaml: not checked: flags[2]: the files it names are not read, for its connection is not read",
        ],
    },
    Whole {
        name: "a member id written twice in a segments file is not named",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: segs.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "segs.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: q, members: {MARKER: 1, MARKER: 2}}\n  - {name: r, members: [{MARKER: 1, MARKER: 2}]}\n",
            ),
        ],
        want: &[
            "error: segs.yaml: segments[0].members: a key there is not allowed: it is written twice at line 4 (named by flagsets/a.yaml)",
            "error: segs.yaml: segments[0].members: decode error at line 4 (named by flagsets/a.yaml)",
            "error: segs.yaml: segments[1].members[0]: a key there is not allowed: it is written twice at line 5 (named by flagsets/a.yaml)",
            "error: segs.yaml: segments[1].members[0]: decode error at line 5 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a key written twice below a value of a flag is not named, a setting and a name are",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: {MARKER: 1, MARKER: 2}, b: 1, b: 2}\n  defaultRule: {variation: a}\n  metadata: {owner: {MARKER: 1, MARKER: 2}}\n  targeting:\n    - {name: n, query: q, query: r, variation: a}\n  scheduledRollout:\n    - {date: 2030-01-01T00:00:00Z, variations: {c: [{MARKER: 1, MARKER: 2}]}}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: f.metadata.owner: a key there is not allowed: it is written twice at line 4 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.scheduledRollout[0].variations.c[0]: a key there is not allowed: it is written twice at line 8 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[0].query: the key is written twice at line 6 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.variations.a: a key there is not allowed: it is written twice at line 2 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.variations.b: the key is written twice at line 2 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 2: f.variations: all variations should have the same type (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 6: f.targeting[0]: invalid query (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a sentinel block without masterName is told as lacking it",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, sentinel: {addresses: [a:1]}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.v.sentinel (the GLIDE client has no Sentinel discovery; give the endpoint in addresses): not supported by semaffore (line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: missing field `masterName` at line 4 column 6",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a sentinel block without addresses is told as lacking them",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, sentinel: {masterName: m}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.v.sentinel (the GLIDE client has no Sentinel discovery; give the endpoint in addresses): not supported by semaffore (line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: missing field `addresses` at line 4 column 6",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "an empty sentinel block is told as lacking both",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, sentinel: {}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.v.sentinel (the GLIDE client has no Sentinel discovery; give the endpoint in addresses): not supported by semaffore (line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: missing field `addresses` at line 4 column 6",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: missing field `masterName` at line 4 column 6",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a flag file entry without key is told as lacking it",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, addresses: [a:1], flagFiles: [{prefix: p}]}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: missing field `key` at line 4 column 6 (connections.v.flagFiles[0], line 4)",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a later flag file entry without key is told as lacking it",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, addresses: [a:1], flagFiles: [{key: k.json}, {prefix: p}]}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: missing field `key` at line 4 column 6 (connections.v.flagFiles[1], line 4)",
            "warning: bootstrap.yaml: ignored: connections.v.flagFiles",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a refused masterName is not told as missing",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, sentinel: {addresses: [a:1], masterName: [x]}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.v.sentinel (the GLIDE client has no Sentinel discovery; give the endpoint in addresses): not supported by semaffore (line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: invalid value, expected a string at line 4 column 6 (connections.v.sentinel.masterName, line 4)",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "refused sentinel addresses are not told as missing",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, sentinel: {addresses: 7, masterName: m}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.v.sentinel (the GLIDE client has no Sentinel discovery; give the endpoint in addresses): not supported by semaffore (line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: invalid value, expected a sequence at line 4 column 6 (connections.v.sentinel.addresses, line 4)",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a refused flag file key is not told as missing",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, addresses: [a:1], flagFiles: [{key: [x]}]}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: yaml: connections.v: invalid value, expected a string at line 4 column 6 (connections.v.flagFiles[0], line 4)",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a refused flushInterval does not hide the brace of the key prefix",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, addresses: [a:1]}\nexporters: {u: {kind: valkey, connection: v, keyPrefix: \"a{b}\", flushInterval: soon, eventType: usage}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: exporter \"u\": keyPrefix must not hold a brace",
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.u: expected a positive duration such as \"30s\" at line 5 column 12 (exporters.u.flushInterval, line 5)",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a refused step date makes no incomplete rollout",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {on: true, off: false}\n  defaultRule: {variation: on}\n  scheduledRollout:\n    - {date: soon, targeting: [{name: r, query: 'a eq \"1\"', progressiveRollout: {initial: {variation: on, percentage: 0, date: 2020-01-01T00:00:00Z}}}]}\n    - {date: 2020-02-01T00:00:00Z, targeting: [{name: r, progressiveRollout: {end: {variation: off, percentage: 100, date: 2020-03-01T00:00:00Z}}}]}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: f.scheduledRollout[0].date: expected a timestamp: RFC 3339 such as 2030-01-01T12:00:00Z or 2030-01-01T12:00:00+02:00, or without a zone (UTC) such as 2030-01-01T12:00:00, 2030-01-01 12:00:00 or 2030-01-01 at line 5 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a connection named like the stand-in is still told as undeclared",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  jitter: 7\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {connection: unwritten-field, prefix: sets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connection: \"<name on line 8 column 20>\" is not a connection of the file (flagSets.sources[1].connection, line 8)",
            "error: bootstrap.yaml: flagSets.jitter: expected a number from 0 up to, not including, 1 (line 5)",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "refused flag files of one connection leave the rules of another",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  a: {type: valkey, addresses: ['h:1'], flagFiles: 7}\n  b: {type: valkey, addresses: ['h:1'], flagFiles: [{key: k.json}, {key: k.json}]}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.b.flagFiles[1]: duplicate name: same key as flagFiles[0] (line 5)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.a: invalid value, expected a sequence at line 4 column 6 (connections.a.flagFiles, line 4)",
            "warning: bootstrap.yaml: ignored: connections.b.flagFiles",
            "warning: bootstrap.yaml: not checked: connections.a: the store is not dialled",
            "warning: bootstrap.yaml: not checked: connections.b: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "an exporter on a connection that is not read is not told again",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  vk: {type: [1]}\nexporters:\n  x: {kind: valkey, connection: vk, eventType: usage}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "warning: bootstrap.yaml: not checked: the files of the folder: not every entry of connections is read; give each flag connection its folder with --connection-folder NAME=FOLDER",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.vk.type: invalid value, expected variant identifier at line 4 column 14",
            "warning: bootstrap.yaml: not checked: connections.vk: it is not read, so nothing that goes through it is checked",
        ],
    },
    Whole {
        name: "a refused date of a scheduled rollout is told alone",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "m:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - date: 2030-01-01T00:00:00Z\n      defaultRule:\n        progressiveRollout:\n          initial: {variation: a, date: nope}\n          end: {variation: a, date: 2031-01-01T00:00:00Z}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: m.scheduledRollout[0].defaultRule.progressiveRollout.initial.date: expected a timestamp: RFC 3339 such as 2030-01-01T12:00:00Z or 2030-01-01T12:00:00+02:00, or without a zone (UTC) such as 2030-01-01T12:00:00, 2030-01-01 12:00:00 or 2030-01-01 at line 8 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a variation of a scheduled step with a refused value is still declared",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "v:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - date: 2030-01-01T00:00:00Z\n      variations: {b: 2030-01-01, c: 1}\n      defaultRule: {variation: b}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: v.scheduledRollout[0].variations.b: invalid-value at line 6 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a null scheduled step keeps its place",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "n:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - ~\n    - {date: 2030-01-01T00:00:00Z, defaultRule: {variation: zz}}\n    - 7\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: line 6: n.scheduledRollout[1]: invalid variation: it does not exist (named by flagsets/a.yaml)",
            "error: flags/a.yaml: n.scheduledRollout[2]: decode error at line 7 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a flag named below another hides none of its faults",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "a:\n  variations: {x: 1}\na.defaultRule:\n  variations: {x: 1}\n  defaultRule: {variation: [1]}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: a.defaultRule.defaultRule.variation: decode error at line 5 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 1: a.defaultRule: missing default rule (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "an unknown startup value and a negative maxOverdue are told once, as what they are",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: ., startup: zz}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\nsegments: {resolver: {maxOverdue: -1}}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: segments.resolver.maxOverdue: invalid value: expected at least 1 (line 7)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.control: invalid value, expected `skip` at line 3 column 12 (connections.control.startup, line 3)",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a rule after a null one keeps its place in the list",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "h:\n  variations: {a: 1}\n  targeting:\n    - null\n    - {query: 'a eq 1', variation: nope}\n  defaultRule: {variation: a}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: line 5: h.targeting[1]: invalid variation: it does not exist (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a refused name or credentials type hides only the rules that read it",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  s: {type: s3, bucket: b, region: r, credentials: {type: [1], roleArn: [1], sessionName: [1], externalId: {}}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\nserver:\n  listeners:\n    - {name: [1], address: nope, maxConnections: -1}\n",
        )],
        want: &[
            "warning: bootstrap.yaml: not checked: server.listeners[0].address: the address is not bound",
            "error: bootstrap.yaml: bootstrap file: server.listeners[0].address: invalid value: expected host:port such as :1031 (line 10)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.s: invalid value, expected a string at line 4 column 6 (connections.s.credentials.roleArn, line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.s: invalid value, expected a string at line 4 column 6 (connections.s.credentials.sessionName, line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.s: invalid value, expected string or map at line 4 column 6 (connections.s.credentials.type, line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: server.listeners[0].name: invalid value, expected a string at line 10 column 14",
            "error: bootstrap.yaml: server.listeners[0].maxConnections: expected zero (no cap) or more (line 10)",
            "warning: bootstrap.yaml: not checked: connections.s.credentials: the secret is not resolved",
            "warning: bootstrap.yaml: not checked: connections.s: the bucket is not read and no credentials are looked up",
            "warning: bootstrap.yaml: not checked: the files of the folder: the file declares several flag connections (control, s); give each its folder with --connection-folder NAME=FOLDER",
        ],
    },
    Whole {
        name: "a refused rule name or variation called name hides no other fault of its flag",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  targeting:\n    - {name: [1], query: 'a eq 1', variation: nope}\n  defaultRule: {name: {a: 1}, percentage: {}}\ng:\n  variations: {name: 2030-01-01, a: 1}\n  defaultRule: {variation: nope}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: f.defaultRule.name: decode error at line 5 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[0].name: decode error at line 4 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: g.variations.name: invalid-value at line 7 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 4: f.targeting[0]: invalid variation: it does not exist (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 5: f.defaultRule: invalid percentages: should not be empty (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 8: g.defaultRule: invalid variation: it does not exist (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a connection name that holds a value after a colon is told by its place",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  \"password:MARKER\": {type: valkey, addresses: ['h:1']}\n  \"token:MARKER\": {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {connection: \"token:MARKER\", prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.<name on line 4 column 3>: name does not match ^[a-z][a-z0-9-]{0,62}$",
            "error: bootstrap.yaml: connections.<name on line 5 column 3>: name does not match ^[a-z][a-z0-9-]{0,62}$",
            "warning: bootstrap.yaml: not checked: connections.<name on line 4 column 3>: the store is not dialled",
            "warning: bootstrap.yaml: not checked: the files of the folder: the file declares several flag connections (<name on line 5 column 3>, control); give each its folder with --connection-folder NAME=FOLDER",
        ],
    },
    Whole {
        name: "a refused value of the bootstrap file still counts as written for the rules of what goes together",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  s: {type: s3, bucket: b, region: r, credentials: {type: chain, roleArn: [MARKER]}}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\nauth: {adminKeys: [{fromEnv: [MARKER], fromFile: x}]}\nserver:\n  listeners:\n    - {name: a, address: ':1', protocols: [http1], tls: {keyFile: [MARKER]}}\n",
        )],
        want: &[
            "warning: bootstrap.yaml: not checked: server.listeners[0].address: the address is not bound",
            "error: bootstrap.yaml: auth.adminKeys[0]: a secret takes exactly one of fromEnv, fromEnvB64, fromFile (line 8)",
            "error: bootstrap.yaml: bootstrap file: connections.s.credentials.roleArn: key not allowed here: not valid for Type \"chain\" (line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: auth.adminKeys[0]: data did not match any variant of untagged enum AdminKey at line 8 column 20 (auth.adminKeys[0].fromEnv, line 8)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.s: invalid value, expected a string at line 4 column 6 (connections.s.credentials.roleArn, line 4)",
            "error: bootstrap.yaml: bootstrap file: yaml: server.listeners[0].tls.keyFile: invalid value, expected a string at line 11 column 67",
            "error: bootstrap.yaml: server.listeners[0].tls.certFile: certFile and keyFile go together (line 11)",
            "warning: bootstrap.yaml: not checked: auth.adminKeys[0]: the secret is not resolved",
            "warning: bootstrap.yaml: not checked: connections.s: the bucket is not read and no credentials are looked up",
            "warning: bootstrap.yaml: not checked: the files of the folder: the file declares several flag connections (control, s); give each its folder with --connection-folder NAME=FOLDER",
        ],
    },
    Whole {
        name: "a definition whose name does not read is still judged against its connection",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: [1], connection: control}\n  - {name: [2], connection: control}\n",
            ),
        ],
        want: &[
            "error: flags/s.yaml: line 4: segments[0].connection: the connection cannot serve this definition",
            "error: flags/s.yaml: line 5: segments[1].connection: the connection cannot serve this definition",
            "error: flags/s.yaml: segments[0].name: decode error at line 4 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[1].name: decode error at line 5 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "each refused value of an exporter has its own line with its field",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  v: {type: valkey, addresses: [\"h:6379\"]}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\nexporters:\n  e:\n    kind: valkey\n    connection: v\n    eventType: usage\n    flushInterval: MARKER\n    drainTimeout: MARKER\n    blockTimeout: MARKER\n    retry: {initialBackoff: MARKER, maxBackoff: MARKER}\n    meta: {a: [MARKER], b: [MARKER]}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.e: expected a positive duration such as \"30s\" at line 9 column 3 (exporters.e.blockTimeout, line 15)",
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.e: expected a positive duration such as \"30s\" at line 9 column 3 (exporters.e.drainTimeout, line 14)",
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.e: expected a positive duration such as \"30s\" at line 9 column 3 (exporters.e.flushInterval, line 13)",
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.e: expected a positive duration such as \"30s\" at line 9 column 3 (exporters.e.retry.initialBackoff, line 16)",
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.e: expected a positive duration such as \"30s\" at line 9 column 3 (exporters.e.retry.maxBackoff, line 16)",
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.e: invalid value, expected a string at line 9 column 3 (exporters.e.meta.a, line 17)",
            "error: bootstrap.yaml: bootstrap file: yaml: exporters: exporters.e: invalid value, expected a string at line 9 column 3 (exporters.e.meta.b, line 17)",
            "warning: bootstrap.yaml: not checked: connections.v: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "an unknown key of an lru block hides no rule of the block",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: q\n    connection: control\n    mode: lookup\n    lru: {maxEntries: 0, shards: 0, other: 1}\n",
            ),
        ],
        want: &[
            "error: flags/s.yaml: line 5: segments[0].connection: the connection cannot serve this definition",
            "error: flags/s.yaml: line 7: segments[0].lru.maxEntries: must be at least 1 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 7: segments[0].lru.shards: must be at least 1 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[0].lru: decode error at line 7 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a refused value of a set file entry hides no rule of the entry",
        files: &[(
            "flagsets/a.yaml",
            "public: true\nflags:\n  - {connection: [MARKER], key: /a.yaml}\n  - {connection: [MARKER], key: ../a.yaml, prefix: /b}\n  - {prefix: [MARKER], connection: nowhere}\n",
        )],
        want: &[
            "error: control/flagsets/a.yaml: line 3: flags[0]: a key or prefix must not start with a slash",
            "error: control/flagsets/a.yaml: line 4: flags[1]: a key or prefix must not hold a . or .. element",
            "error: control/flagsets/a.yaml: line 4: flags[1]: a key or prefix must not start with a slash",
            "error: control/flagsets/a.yaml: line 4: flags[1]: each entry sets exactly one of key and prefix",
            "error: control/flagsets/a.yaml: line 5: flags[2].connection: connection \"<name on line 5 column 45>\" is not one that holds files",
            "error: control/flagsets/a.yaml: yaml: flags[0].connection: invalid value, expected a string at line 3 column 18",
            "error: control/flagsets/a.yaml: yaml: flags[1].connection: invalid value, expected a string at line 4 column 18",
            "error: control/flagsets/a.yaml: yaml: flags[2].prefix: invalid value, expected a string at line 5 column 14",
            "warning: control/flagsets/a.yaml: not checked: flags[0]: the files it names are not read, for its connection is not read",
            "warning: control/flagsets/a.yaml: not checked: flags[1]: the files it names are not read, for its connection is not read",
            "warning: control/flagsets/a.yaml: not checked: flags[2]: the files it names are not read, for its key or prefix is not read",
        ],
    },
    Whole {
        name: "a refused value of a segment definition hides no rule of the values beside it",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: q, connection: control, mode: lookup, version: {key: [MARKER], interval: zz}}\n  - {name: r, connection: [MARKER], layout: keys, version: {interval: 5s}}\n  - {name: s, members: MARKER, mode: lookup}\n",
            ),
        ],
        want: &[
            "error: flags/s.yaml: line 4: segments[0].connection: the connection cannot serve this definition",
            "error: flags/s.yaml: line 4: segments[0].version.interval: is not a duration such as 5s (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 5: segments[1].layout: the keys layout is lookup-only (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 5: segments[1].version.interval: needs a key (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 6: segments[2].mode: is for a dynamic segment: a static segment has members (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[0].version.key: decode error at line 4 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[1].connection: decode error at line 5 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[2].members: decode error at line 6 (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "more refused values than are told leave the broken rules of the flag told",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  targeting:\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n    - {query: x eq 1, variation: a, disable: [1]}\n  defaultRule: {variation: zz}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: f.targeting[0].disable: decode error at line 4 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[10].disable: decode error at line 14 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[11].disable: decode error at line 15 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[12].disable: decode error at line 16 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[13].disable: decode error at line 17 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[14].disable: decode error at line 18 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[15].disable: decode error at line 19 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[16].disable: decode error at line 20 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[17].disable: decode error at line 21 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[18].disable: decode error at line 22 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[19].disable: decode error at line 23 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[1].disable: decode error at line 5 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[2].disable: decode error at line 6 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[3].disable: decode error at line 7 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[4].disable: decode error at line 8 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[5].disable: decode error at line 9 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[6].disable: decode error at line 10 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[7].disable: decode error at line 11 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[8].disable: decode error at line 12 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.targeting[9].disable: decode error at line 13 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f: 2 more faults are not told (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 26: f.defaultRule: invalid variation: it does not exist (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a set file entry and a segment definition with two kinds at once hide no other fault",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - {key: /x.yaml, prefix: ../y}\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: q, connection: main, members: [a, a], version: {interval: '5s'}}\n",
            ),
        ],
        want: &[
            "error: control/flagsets/a.yaml: line 3: flags[0]: a key or prefix must not hold a . or .. element",
            "error: control/flagsets/a.yaml: line 3: flags[0]: a key or prefix must not start with a slash",
            "error: control/flagsets/a.yaml: line 3: flags[0]: each entry sets exactly one of key and prefix",
            "error: flags/s.yaml: line 4: segments[0].members[1]: is a duplicate of an earlier member (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 4: segments[0].version.interval: needs a key (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 4: segments[0]: has both a connection (dynamic) and members (static): give one (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a null and a refused rule move no later place",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "k:\n  variations: {a: 1}\n  targeting:\n    - ~\n    - 9\n    - {query: 'x eq 1', variation: zz}\n  defaultRule: {variation: a}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: k.targeting[1]: decode error at line 5 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 6: k.targeting[2]: invalid variation: it does not exist (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "one valkey connection with five faults",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  seg:\n    type: valkey\n    addresses: [nope]\n    db: MARKER\n    atomic: MARKER\n    timeouts: {io: MARKER}\n    password: {fromEnv: A, fromFile: b}\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.seg.password: a secret takes exactly one of fromEnv, fromEnvB64, fromFile (line 9)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.seg: expected a positive duration such as \"30s\" at line 4 column 5 (connections.seg.timeouts.io, line 8)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.seg: invalid value, expected a boolean at line 4 column 5 (connections.seg.atomic, line 7)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.seg: invalid value, expected i64 at line 4 column 5 (connections.seg.db, line 6)",
            "error: bootstrap.yaml: connections.seg.addresses[0]: invalid value: expected host:port (line 5)",
            "warning: bootstrap.yaml: not checked: connections.seg.password: the secret is not resolved",
            "warning: bootstrap.yaml: not checked: connections.seg: the store is not dialled",
            "warning: bootstrap.yaml: connections.seg: valkey password is sent without TLS",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "one s3 connection with five faults",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  bk:\n    type: s3\n    credentials: {type: MARKER}\n    endpoint: MARKER\n    caBundleFile: ca.pem\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {connection: bk, prefix: b/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: S3 connection `bk`: caBundleFile is not supported",
            "error: bootstrap.yaml: bootstrap file: connections.bk.endpoint: expected an http or https URL (line 7)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.bk: invalid value, expected one of ``, `chain`, `static`, `assumeRole`, `webIdentity` at line 5 column 5 (connections.bk.credentials.type, line 6)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.bk: missing field `region` at line 5 column 5",
            "error: bootstrap.yaml: flagSets.sources[1].connection: connection \"bk\" sets no bucket (line 12)",
            "warning: bootstrap.yaml: not checked: connections.bk: the bucket is not read and no credentials are looked up",
            "warning: bootstrap.yaml: not checked: the files of the folder: the file declares several flag connections (bk, control); give each its folder with --connection-folder NAME=FOLDER",
        ],
    },
    Whole {
        name: "an unknown key of server beside the other faults of it",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\nnotifiers: [x]\nserver:\n  frob: MARKER\n  unixSocketPath: /x\n  configSync: {minInterval: 1ms}\n  listeners:\n    - {name: api, address: nope, protocols: [h2c, h2], extra: 1}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: server.listeners[0].address: invalid value: expected host:port such as :1031 (line 13)",
            "error: bootstrap.yaml: bootstrap file: yaml: server.listeners[0]: unknown field `<name on line 13 column 56>`, expected one of `tls`, `name`, `address`, `role`, `protocols`, `maxConnections` at line 13 column 56",
            "error: bootstrap.yaml: bootstrap file: yaml: server: unknown field `<name on line 9 column 3>`, expected one of `inProcessEvaluation`, `streams`, `ofrepEventStream`, `validateFlags`, `collector`, `unixSocketPath`, `unixSocketMode`, `listeners`, `shutdown`, `ops`, `evaluation`, `configSync`, `allowContextDateTime`, `versionHeader`, `hideBanner` at line 9 column 3",
            "error: bootstrap.yaml: server.configSync.minInterval: expected at least 1s (line 11)",
            "error: bootstrap.yaml: server.listeners[0].protocols[0]: h2c is HTTP/2 over cleartext: not with tls or h2 (use h2) (line 13)",
            "error: bootstrap.yaml: server.unixSocketPath: not supported by semaffore (line 10)",
            "warning: bootstrap.yaml: ignored: notifiers",
            "warning: bootstrap.yaml: not checked: server.listeners[0].address: the address is not bound",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "unknown keys of flagSets, tracing and a listener beside their rules",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  jitter: 7\n  nope: 1\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {connection: nowhere, prefix: a/}\nobservability:\n  tracing: {bogus: 1, otlpEndpoint: 'ftp://x', skipPaths: [x]}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connection: \"<name on line 9 column 20>\" is not a connection of the file (flagSets.sources[1].connection, line 9)",
            "error: bootstrap.yaml: bootstrap file: yaml: flagSets: unknown field `<name on line 6 column 3>`, expected one of `pollInterval`, `jitter`, `maxObjects`, `eventAccelerator`, `sources` at line 6 column 3",
            "error: bootstrap.yaml: bootstrap file: yaml: observability.tracing: unknown field `<name on line 11 column 13>`, expected one of `otlpEndpoint`, `serviceName`, `sampler`, `skipPaths`, `spanAttributes`, `trustedCaller` at line 11 column 13",
            "error: bootstrap.yaml: flagSets.jitter: expected a number from 0 up to, not including, 1 (line 5)",
            "error: bootstrap.yaml: observability.tracing.otlpEndpoint: expected an http or https URL with a host and no user name or password (line 11)",
            "error: bootstrap.yaml: observability.tracing.skipPaths[0]: expected a path that starts with /, an entry ending in * is a prefix (line 11)",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "an unknown key and no path of the flag connection",
        files: &[
            (
                "bootstrap.yaml",
                "version: 2\nconnections:\n  control: {type: file, colour: MARKER}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
            ),
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            ("flags/a.yaml", "f:\n  variations: {a: 1}\n"),
        ],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.control.path: required value missing (line 3)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.control: unknown field `<name on line 3 column 25>`, expected one of `maxRequestsPerSecond`, `path`, `startup` at line 3 column 25",
            "error: flags/a.yaml: line 1: f.defaultRule: missing default rule (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "an unknown key of the flag connection checks its files",
        files: &[
            (
                "bootstrap.yaml",
                "version: 2\nconnections:\n  control: {type: file, path: ., colour: MARKER}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
            ),
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            ("flags/a.yaml", "f:\n  variations: {a: 1}\n"),
        ],
        want: &[
            "error: bootstrap.yaml: bootstrap file: yaml: connections.control: unknown field `<name on line 3 column 34>`, expected one of `maxRequestsPerSecond`, `path`, `startup` at line 3 column 34",
            "error: flags/a.yaml: line 1: f.defaultRule: missing default rule (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "a flag connection whose type does not read",
        files: &[
            (
                "bootstrap.yaml",
                "version: 2\nconnections:\n  control: {type: MARKER, path: .}\nflagSets:\n  jitter: 7\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
            ),
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            ("flags/a.yaml", "f:\n  variations: {a: 1}\n"),
        ],
        want: &[
            "warning: bootstrap.yaml: not checked: the files of the folder: not every entry of connections is read; give each flag connection its folder with --connection-folder NAME=FOLDER",
            "error: bootstrap.yaml: bootstrap file: flagSets.jitter: expected a number from 0 up to, not including, 1 (line 5)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.control.type: invalid value, expected one of `file`, `s3`, `valkey`, `azureBlobStorage`, `bitbucket`, `dynamodb`, `github`, `gitlab`, `googleStorage`, `http`, `kinesis`, `kubernetesConfigMap`, `mongodb`, `postgresql`, `redis`, `redshift`, `sqs` at line 3 column 19",
            "warning: bootstrap.yaml: not checked: connections.control: it is not read, so nothing that goes through it is checked",
            "warning: bootstrap.yaml: not checked: flagSets.sources[0]: the files it names are not read, for its connection is not read",
        ],
    },
    Whole {
        name: "a refused value of one connection beside a source of no connection",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\n  seg: {type: valkey, addresses: ['a:1'], db: MARKER}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {connection: nowhere, prefix: a/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connection: \"<name on line 8 column 20>\" is not a connection of the file (flagSets.sources[1].connection, line 8)",
            "error: bootstrap.yaml: bootstrap file: yaml: connections.seg: invalid value, expected i64 at line 4 column 8 (connections.seg.db, line 4)",
            "warning: bootstrap.yaml: not checked: connections.seg: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a repeated key beside a bad name and an unusable type",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  Bad_Name: {type: file, path: .}\n  control: {type: file, path: ., path: MARKER}\n  red: {type: redis}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {connection: red, prefix: a/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connections.<name on line 3 column 3>: name does not match ^[a-z][a-z0-9-]{0,62}$",
            "error: bootstrap.yaml: bootstrap file: connections.control.path: the key is written twice at line 4",
            "error: bootstrap.yaml: connections.red.type: redis: not supported by semaffore (line 5)",
            "warning: bootstrap.yaml: not checked: the files of the folder: the file declares several flag connections (<name on line 3 column 3>, control); give each its folder with --connection-folder NAME=FOLDER",
        ],
    },
    Whole {
        name: "a date and a .nan variation beside unknown variations",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1, b: 2030-01-01, c: .nan}\n  targeting:\n    - {query: 'x eq 1', variation: zz}\n    - {query: 'x eq 1', percentage: {yy: 10, b: 90}}\n  scheduledRollout:\n    - {date: 2030-01-01T00:00:00Z, defaultRule: {variation: ww}}\n  defaultRule: {progressiveRollout: {initial: {variation: vv, date: 2030-01-01T00:00:00Z}, end: {variation: c, percentage: 100, date: 2030-02-01T00:00:00Z}}}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: f.variations.b: invalid-value at line 2 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: f.variations.c: decode error at line 2 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 4: f.targeting[0]: invalid variation: it does not exist (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 5: f.targeting[1]: invalid percentage: a variation does not exist (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 7: f.scheduledRollout[0]: invalid variation: it does not exist (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 8: f.defaultRule: invalid progressive rollout, initial variation does not exist (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "an unreadable end date beside a missing initial date",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule:\n    progressiveRollout:\n      initial: {variation: a}\n      end: {variation: a, date: MARKER}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: f.defaultRule.progressiveRollout.end.date: expected a timestamp: RFC 3339 such as 2030-01-01T12:00:00Z or 2030-01-01T12:00:00+02:00, or without a zone (UTC) such as 2030-01-01T12:00:00, 2030-01-01 12:00:00 or 2030-01-01 at line 6 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 3: f.defaultRule: invalid progressive rollout, a step needs a date (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "an unreadable segment member beside the faults of other members",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: one, members: [u, {x: MARKER}, u, '']}\n  - {name: two, members: [[1], b, b], extra: 1}\n",
            ),
        ],
        want: &[
            "error: flags/s.yaml: line 4: segments[0].members[2]: is a duplicate of an earlier member (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 4: segments[0].members[3]: is empty or longer than 4096 bytes (named by flagsets/a.yaml)",
            "error: flags/s.yaml: line 5: segments[1].members[2]: is a duplicate of an earlier member (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[0].members[1]: decode error at line 4 (named by flagsets/a.yaml)",
            "error: flags/s.yaml: segments[1].members[0]: decode error at line 5 (named by flagsets/a.yaml)",
            "warning: flags/s.yaml: unknown key segments[1].<name on line 5 column 39> is ignored",
        ],
    },
    Whole {
        name: "a refused list element moves no later place",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - MARKER\n    - {connection: nowhere, prefix: a/}\n    - {connection: control, prefix: /x}\n    - {connection: control, prefix: flagsets/}\n    - {connection: control, prefix: flagsets/}\nflags:\n  sources:\n    - {connection: control, key: a.yaml}\n  apiKeys: [[1], k, k]\n",
        )],
        want: &[
            "error: a.yaml: the object does not exist",
            "error: bootstrap.yaml: bootstrap file: connection: \"<name on line 7 column 20>\" is not a connection of the file (flagSets.sources[1].connection, line 7)",
            "error: bootstrap.yaml: bootstrap file: yaml: flagSets.sources[0]: invalid value, expected struct FlagSetSource at line 6 column 7",
            "error: bootstrap.yaml: bootstrap file: yaml: flags.apiKeys[0]: invalid value, expected a string at line 14 column 13",
            "error: bootstrap.yaml: flagSets.sources[2].prefix: expected a key prefix without a leading slash and without .. (line 8)",
            "error: bootstrap.yaml: flagSets.sources[4]: same connection and prefix as flagSets.sources[3] (line 10)",
            "error: bootstrap.yaml: flags.apiKeys[2]: duplicate key: the same API key as flags.apiKeys[1] (line 14)",
        ],
    },
    Whole {
        name: "warnings stand beside faults",
        files: &[
            (
                "bootstrap.yaml",
                "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\nnotifiers: [x]\nauth:\n  adminKeys: ['']\n",
            ),
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: a, members: [u]}\n  - {name: a, members: [v]}\n",
            ),
        ],
        want: &[
            "error: bootstrap.yaml: bootstrap file: auth.adminKeys[0]: an admin key is not empty (line 9)",
            "warning: a: segment a, kept control/flags/s.yaml, skipped control/flags/s.yaml: a segment name is defined twice: the first definition stands, the later one is not loaded",
            "warning: bootstrap.yaml: ignored: notifiers",
        ],
    },
    Whole {
        name: "a name defined twice in a flag set that is not built",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\napiKeys: [MARKER]\nflags:\n  - key: flags/a.yaml\nsegments:\n  - key: flags/s.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: a, members: [u]}\n  - {name: a, members: [v]}\n",
            ),
        ],
        want: &[
            "error: control/flagsets/a.yaml: line 1: public: public: true cannot be combined with apiKeys",
            "warning: a: segment a, kept control/flags/s.yaml, skipped control/flags/s.yaml: a segment name is defined twice: the first definition stands, the later one is not loaded",
        ],
    },
    Whole {
        name: "an unknown key of a set file entry still has its file read",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n  - {key: flags/b.yaml, colour: MARKER}\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            ("flags/b.yaml", "g:\n  variations: {a: 1}\n"),
        ],
        want: &[
            "error: control/flagsets/a.yaml: yaml: flags[1]: unknown field `<name on line 4 column 25>`, expected one of `connection`, `key`, `prefix` at line 4 column 25",
            "error: flags/b.yaml: line 1: g.defaultRule: missing default rule (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "every share, variation and step of one rule",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1, b: ~, c: ~}\n  targeting:\n    - {query: 'x eq 1', percentage: {yy: 0, zz: 0}}\n    - {query: 'x eq 1', progressiveRollout: {initial: {}, end: {}}}\n  defaultRule: {progressiveRollout: {end: {variation: zz}}}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: line 2: f.variations: nil value for variation b (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 2: f.variations: nil value for variation c (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 4: f.targeting[0]: invalid percentage: a variation does not exist (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 4: f.targeting[0]: invalid percentages: should not be equal to 0 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 5: f.targeting[1]: invalid progressive rollout, a step needs a date (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 5: f.targeting[1]: invalid progressive rollout, a step needs a variation (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 6: f.defaultRule: invalid progressive rollout, a step needs a date (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 6: f.defaultRule: invalid progressive rollout, end variation does not exist (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 6: f.defaultRule: invalid progressive rollout, initial and end steps are required (named by flagsets/a.yaml)",
        ],
    },
    Whole {
        name: "every fault of the blocks a load stops at",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\nobservability:\n  tracing:\n    otlpEndpoint: 'ftp://x'\n    skipPaths: [x, y]\nserver:\n  unixSocketPath: /x\n  unixSocketMode: '0660'\n  listeners:\n    - {name: api, address: ':1', tls: {certFile: a, minVersion: '1.1'}}\n    - {name: ops, role: ops, address: ':2', protocols: [h2c, h2c, h2]}\n",
        )],
        want: &[
            "warning: bootstrap.yaml: not checked: server.listeners[0].address: the address is not bound",
            "warning: bootstrap.yaml: not checked: server.listeners[1].address: the address is not bound",
            "error: bootstrap.yaml: bootstrap file: observability.tracing.skipPaths[0]: expected a path that starts with /, an entry ending in * is a prefix (line 10)",
            "error: bootstrap.yaml: observability.tracing.otlpEndpoint: expected an http or https URL with a host and no user name or password (line 9)",
            "error: bootstrap.yaml: observability.tracing.skipPaths[1]: expected a path that starts with /, an entry ending in * is a prefix (line 10)",
            "error: bootstrap.yaml: server.listeners[0].tls.keyFile: certFile and keyFile go together (line 15)",
            "error: bootstrap.yaml: server.listeners[0].tls.minVersion: expected one of: 1.2, 1.3 (line 15)",
            "error: bootstrap.yaml: server.listeners[1].protocols[0]: h2c is HTTP/2 over cleartext: not with tls or h2 (use h2) (line 16)",
            "error: bootstrap.yaml: server.listeners[1].protocols[1]: h2c is HTTP/2 over cleartext: not with tls or h2 (use h2) (line 16)",
            "error: bootstrap.yaml: server.listeners[1].protocols[1]: same protocol as protocols[0] (line 16)",
            "error: bootstrap.yaml: server.unixSocketMode: not supported by semaffore (line 13)",
            "error: bootstrap.yaml: server.unixSocketPath: not supported by semaffore (line 12)",
            "warning: bootstrap.yaml: not checked: server.listeners[0].tls: the certificate and the key are loaded by the start",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "every wiring and topology fault of a valkey connection",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  seg:\n    type: valkey\n    addresses: ['a:1']\n    sentinel: {masterName: m, addresses: ['b:1']}\n    tls: {enable: true, serverName: n}\n    client: {ReplicaOnly: true, SelectDB: 1}\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: connection \"seg\": tls.serverName (the GLIDE client checks the certificate against the address host) is not supported yet",
            "error: bootstrap.yaml: bootstrap file: connections.seg.sentinel (the GLIDE client has no Sentinel discovery; give the endpoint in addresses): not supported by semaffore (line 3)",
            "error: bootstrap.yaml: connections.seg.client.ReplicaOnly (the GLIDE client finds and follows the topology itself): not supported by semaffore (line 8)",
            "error: bootstrap.yaml: connections.seg.client.SelectDB (the GLIDE client finds and follows the topology itself): not supported by semaffore (line 8)",
            "warning: bootstrap.yaml: not checked: connections.seg: the store is not dialled",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "unknown keys below a block and a lacking field",
        files: &[(
            "bootstrap.yaml",
            "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, prefix: flagsets/}\n    - {prefix: b/, colour: 1}\nflags:\n  apiKeys: ['']\n",
        )],
        want: &[
            "error: bootstrap.yaml: bootstrap file: flags.apiKeys[0]: invalid value: an API key is not empty (line 9)",
            "error: bootstrap.yaml: bootstrap file: yaml: flagSets.sources[1]: missing field `connection` at line 7 column 7",
            "error: bootstrap.yaml: bootstrap file: yaml: flagSets.sources[1]: unknown field `<name on line 7 column 20>`, expected one of `connection`, `prefix`, `key` at line 7 column 20",
            "error: bootstrap.yaml: bootstrap file: yaml: flags: missing field `sources` at line 9 column 3",
            "warning: bootstrap: no flag set file was found under flagSets.sources",
        ],
    },
    Whole {
        name: "a set source with a key on a refused bootstrap file does not name the whole connection",
        files: &[
            (
                "bootstrap.yaml",
                "version: 2\nconnections:\n  control: {type: file, path: .}\nflagSets:\n  sources:\n    - {connection: control, key: flagsets/a.yaml}\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n",
            ),
            (
                "flags/s.yaml",
                "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: a, members: [x]}\n",
            ),
        ],
        want: &[
            "error: bootstrap.yaml: bootstrap file: flagSets.sources[0].key: connection \"control\" is not of type http, github, gitlab, bitbucket, kubernetesConfigMap, mongodb, postgresql or dynamodb: use prefix (line 6)",
            "warning: bootstrap.yaml: not checked: flagSets.sources[0]: it has a key, so no files are read for it",
        ],
    },
    Whole {
        name: "a key written twice below a variation of a step hides no unknown variation of a later step",
        files: &[
            (
                "flagsets/a.yaml",
                "public: true\nflags:\n  - key: flags/a.yaml\n",
            ),
            (
                "flags/a.yaml",
                "f:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n  scheduledRollout:\n    - {date: 2030-01-01T00:00:00Z, variations: {c: {MARKER: 1, MARKER: 2}}}\n    - {date: 2031-01-01T00:00:00Z, defaultRule: {variation: c}}\n",
            ),
        ],
        want: &[
            "error: flags/a.yaml: f.scheduledRollout[0].variations.c: a key there is not allowed: it is written twice at line 5 (named by flagsets/a.yaml)",
            "error: flags/a.yaml: line 6: f.scheduledRollout[1]: invalid variation: it does not exist (named by flagsets/a.yaml)",
        ],
    },
];
