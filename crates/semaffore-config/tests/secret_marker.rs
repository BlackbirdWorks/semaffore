//! A secret written into the bootstrap file, in its place or in a wrong shape, shows in nothing the reading tells: no
//! error, no `Debug` of an accepted document, no name of an ignored key.

use semaffore_config::{Bootstrap, Flags, Overrides, SegmentsDocument, SetFile};

/// A plain word that stands for a secret.
const MARKER: &str = "zqmarkerqz";

const HEAD: &str = "version: 2\nflags: {sources: [{connection: fs, key: a.yaml}]}\n";
const FS: &str = "fs: {type: file, path: data}";

/// One place a secret can be written.
struct Case {
    name: &'static str,
    /// A connection beside the file one; `{M}` is the secret.
    connection: &'static str,
    /// More top-level lines.
    rest: &'static str,
}
const fn connection(name: &'static str, connection: &'static str) -> Case {
    Case {
        name,
        connection,
        rest: "",
    }
}
const fn top(name: &'static str, rest: &'static str) -> Case {
    Case {
        name,
        connection: "",
        rest,
    }
}

const CASES: &[Case] = &[
    top("an admin key", "auth: {adminKeys: ['{M}']}"),
    top(
        "an admin key that is refused elsewhere",
        "auth: {adminKeys: ['{M}', '']}",
    ),
    top(
        "an admin key as a map key",
        "auth: {adminKeys: [{'{M}': x}]}",
    ),
    top(
        "an admin key with a colon after it",
        "auth: {adminKeys: [{'{M}': null}]}",
    ),
    top("admin keys that are no list", "auth: {adminKeys: '{M}'}"),
    top("an admin key indented under auth", "auth: {'{M}': x}"),
    connection(
        "a password",
        "v: {type: valkey, addresses: ['h:1'], password: '{M}'}",
    ),
    connection(
        "a password as a map key",
        "v: {type: valkey, addresses: ['h:1'], password: {'{M}': x}}",
    ),
    connection(
        "a password as the only map key",
        "v: {type: valkey, addresses: ['h:1'], password: {'{M}': null}}",
    ),
    connection(
        "a password beside a reference",
        "v: {type: valkey, addresses: ['h:1'], password: {fromEnv: A, '{M}': x}}",
    ),
    connection(
        "a password as a map key written twice",
        "v: {type: valkey, addresses: ['h:1'], password: {'{M}': x, '{M}': y}}",
    ),
    top(
        "an admin key as a map key written twice",
        "auth: {'{M}': x, '{M}': y}",
    ),
    connection(
        "a password in a list",
        "v: {type: valkey, addresses: ['h:1'], password: ['{M}']}",
    ),
    connection(
        "a password as an environment variable name",
        "v: {type: valkey, addresses: ['h:1'], password: {fromEnv: '{M} x'}}",
    ),
    connection(
        "a password in the client block",
        "v: {type: valkey, addresses: ['h:1'], client: {Password: '{M}'}}",
    ),
    connection(
        "a password nested in the client block",
        "v: {type: valkey, addresses: ['h:1'], client: {Auth: {Password: '{M}'}}}",
    ),
    connection(
        "a password in an address",
        "v: {type: valkey, addresses: ['u:{M}@h:1']}",
    ),
    connection(
        "a secret access key",
        "s: {type: s3, region: r, credentials: {type: static, accessKeyId: {fromEnv: A}, secretAccessKey: '{M}'}}",
    ),
    connection(
        "a secret access key as a map key",
        "s: {type: s3, region: r, credentials: {type: static, accessKeyId: {fromEnv: A}, secretAccessKey: {'{M}': x}}}",
    ),
    connection(
        "an access key id as a map key",
        "s: {type: s3, region: r, credentials: {type: static, accessKeyId: {'{M}': x}}}",
    ),
    connection(
        "a session token as a map key",
        "s: {type: s3, region: r, credentials: {type: static, sessionToken: {'{M}': x}}}",
    ),
    connection(
        "an external id as a map key",
        "s: {type: s3, region: r, credentials: {type: assumeRole, roleArn: a, externalId: {'{M}': x}}}",
    ),
    connection(
        "user information in an endpoint",
        "s: {type: s3, region: r, endpoint: 'http://u:{M}@h:1'}",
    ),
    connection(
        "a token as the user of an endpoint",
        "s: {type: s3, region: r, endpoint: 'https://{M}@h'}",
    ),
    connection(
        "user information in a token service endpoint",
        "s: {type: s3, region: r, credentials: {type: assumeRole, roleArn: a, stsEndpoint: 'http://u:{M}@h'}}",
    ),
    connection(
        "a password in the client block of a bucket",
        "s: {type: s3, region: r, client: {secretAccessKey: '{M}'}}",
    ),
    top(
        "user information in a collector endpoint",
        "observability: {tracing: {otlpEndpoint: 'http://u:{M}@h:1'}}",
    ),
    top(
        "user information in a collector address",
        "observability: {tracing: {otlpEndpoint: 'u:{M}@h:1'}}",
    ),
    top(
        "a key of a certificate",
        "server: {listeners: [{name: api, tls: {key: '{M}'}}]}",
    ),
    top(
        "a key of a certificate as a map key",
        "server: {listeners: [{name: api, tls: {key: {'{M}': x}}}]}",
    ),
    // written without the blank, `password:{M}` is one key, the value part of it
    connection(
        "a password glued to its key",
        "v: {type: valkey, addresses: ['h:1'], password:{M}}",
    ),
    connection(
        "a sentinel password glued to its key",
        "v: {type: valkey, addresses: ['h:1'], sentinel: {masterName: m, password:{M}}}",
    ),
    connection(
        "a secret access key glued to its key",
        "s: {type: s3, region: r, credentials: {type: static, accessKeyId: {fromEnv: A}, secretAccessKey:{M}}}",
    ),
    connection(
        "a password glued to its key in the client block",
        "v: {type: valkey, addresses: ['h:1'], client: {password:{M}}}",
    ),
    connection(
        "a password glued to its key in the client block of a bucket",
        "s: {type: s3, region: r, client: {secretAccessKey:{M}}}",
    ),
    connection(
        "a password glued to its key among the connections",
        "password:{M}",
    ),
    top(
        "a key of a certificate glued to its name",
        "server: {listeners: [{name: api, tls: {key:{M}}}]}",
    ),
    top(
        "a certificate",
        "server: {listeners: [{name: api, tls: {cert: '{M}'}}]}",
    ),
    top(
        "a certificate as a map key",
        "server: {listeners: [{name: api, tls: {cert: {'{M}': x}}}]}",
    ),
    top(
        "a certificate glued to its name",
        "server: {listeners: [{name: api, tls: {cert:{M}}}]}",
    ),
    top("a password glued to its key at the root", "password:{M}: x"),
    top(
        "a password glued to the name of an exporter that is no map",
        "exporters: {password:{M}: x}",
    ),
    top(
        "a password glued to the name of an exporter that breaks a rule",
        "exporters: {password:{M}: {kind: valkey}}",
    ),
    top(
        "a password glued to a connection reference",
        "exporters: {e: {kind: valkey, eventType: usage, connection: 'password:{M}'}}",
    ),
    connection(
        "a password glued to the name of a directory connection",
        "password:{M}: {type: file}",
    ),
    connection(
        "a password glued to the name of a bucket connection",
        "password:{M}: {type: s3, region: ''}",
    ),
    connection(
        "a password glued to the name of a valkey connection",
        "password:{M}: {type: valkey}",
    ),
    connection(
        "a password glued to the name of a sentinel connection",
        "password:{M}: {type: valkey, addresses: [], sentinel: {masterName: m, addresses: ['h:1']}}",
    ),
    top(
        "a password glued to the connection of a source",
        "flagSets: {sources: [{connection: 'password:{M}', key: a.yaml}]}",
    ),
    Case {
        name: "a password glued to the name of a connection with no adapter that flags use",
        connection: "password:{M}: {type: http}",
        rest: "flagSets: {sources: [{connection: 'password:{M}', key: a.yaml}]}",
    },
    top(
        "a password in an allowed origin while both streams are off",
        "server: {streams: {sse: {enabled: false}, websocket: {enabled: false}, allowedOrigins: ['https://u:{M}@example.com']}}",
    ),
    top(
        "a password glued to the name of an exporter that has no valkey connection",
        "exporters: {password:{M}: {kind: valkey, eventType: usage, connection: fs}}",
    ),
];

#[test]
fn a_secret_is_told_nowhere() {
    let mut shown = Vec::new();
    // under Miri a spread sample of the places: a reading takes many seconds there and this crate has no `unsafe` code
    for case in semaffore_testhelpers::sample(CASES.iter().collect(), 14) {
        let connections = if case.connection.is_empty() {
            format!("connections: {{{FS}}}")
        } else {
            format!("connections: {{{FS}, {}}}", case.connection)
        };
        let yaml = format!("{HEAD}{connections}\n{}\n", case.rest).replace("{M}", MARKER);
        let told = match semaffore_testhelpers::bootstrap(&yaml) {
            Ok(read) => {
                let ignored: Vec<String> = read.ignored.iter().map(ToString::to_string).collect();
                format!("{read:?} {ignored:?}")
            }
            Err(error) => format!("{error} {error:?}"),
        };
        let told = format!("{told} {}", checked(&yaml));
        if told.contains(MARKER) {
            shown.push(format!("{}: {told}", case.name));
        }
    }
    assert!(shown.is_empty(), "{shown:#?}");
}

/// Everything a check reads of a bootstrap file.
fn checked(yaml: &str) -> String {
    let checked = Bootstrap::check_rules(yaml, &Overrides::default());
    format!(
        "{:?} {:?} {:?}",
        checked.faults,
        checked.rules,
        Bootstrap::read_faults(yaml)
    )
}

/// A key of a mapping written where a secret or an address belongs, `{M}`.
const KEYS: &[&str] = &[
    "{'{M}': x}",
    "{'{M}': null}",
    "{'{M}': x, '{M}': y}",
    "[{'{M}': null}]",
    "[{'{M}': x, '{M}': y}]",
    "{a: {'{M}': x, '{M}': y}}",
    "{fromEnv: {'{M}': x}}",
    "{fromEnv: A, 'fromEnv.{M}': x}",
    "[x, {'{M}': {'{M}': x}}]",
];

/// Every secret setting of a bootstrap file, with `{K}` in its place.
const SETTINGS: &[&str] = &[
    "auth: {K}",
    "auth: {adminKeys: {K}}",
    "flags: {sources: [{connection: fs, key: a.yaml}], apiKeys: {K}}",
    "connections: {v: {type: valkey, addresses: ['h:1'], password: {K}}}",
    "connections: {v: {type: valkey, addresses: {K}}}",
    "connections: {s: {type: s3, bucket: b, endpoint: {K}}}",
    "connections: {s: {type: s3, bucket: b, credentials: {type: static, accessKeyId: {K}, secretAccessKey: {fromEnv: B}}}}",
    "connections: {s: {type: s3, bucket: b, credentials: {type: static, accessKeyId: {fromEnv: A}, secretAccessKey: {K}}}}",
    "connections: {s: {type: s3, bucket: b, credentials: {type: static, accessKeyId: {fromEnv: A}, secretAccessKey: {fromEnv: B}, sessionToken: {K}}}}",
    "connections: {s: {type: s3, bucket: b, credentials: {type: assumeRole, roleArn: r, externalId: {K}}}}",
    "connections: {s: {type: s3, bucket: b, credentials: {type: assumeRole, roleArn: r, stsEndpoint: {K}}}}",
    "server: {listeners: [{name: api, address: ':1', tls: {certFile: c, key: {K}}}]}",
    "observability: {tracing: {otlpEndpoint: {K}}}",
];

#[test]
fn a_key_below_a_secret_setting_is_never_told() {
    let mut shown = Vec::new();
    for (at, setting) in SETTINGS.iter().enumerate() {
        // under Miri, where a reading takes many seconds, one key for each setting, each key in turn
        let (skip, take) = if cfg!(miri) {
            (at % KEYS.len(), 1)
        } else {
            (0, KEYS.len())
        };
        for key in KEYS.iter().skip(skip).take(take) {
            let yaml =
                format!("version: 2\n{}\n", setting.replace("{K}", key)).replace("{M}", MARKER);
            let load = match semaffore_testhelpers::bootstrap(&yaml) {
                Ok(read) => format!("{read:?} {:?}", read.ignored),
                Err(error) => format!("{error} {error:?}"),
            };
            let told = format!("{load} {}", checked(&yaml));
            if told.contains(MARKER) {
                shown.push(format!("{setting} {key}: {told}"));
            }
        }
    }
    for key in semaffore_testhelpers::sample(KEYS.to_vec(), 3) {
        let yaml = format!("apiKeys: {key}\nflags: [{{connection: v, key: f.yaml}}]\n")
            .replace("{M}", MARKER);
        let load = SetFile::from_yaml(&yaml).map_err(|e| format!("{e} {e:?}"));
        let told = format!("{load:?} {:?}", SetFile::read_faults(&yaml));
        if told.contains(MARKER) {
            shown.push(format!("a set file {key}: {told}"));
        }
    }
    assert!(shown.is_empty(), "{} {shown:#?}", shown.len());
}

/// One entry with a name to judge.
struct Named {
    name: &'static str,
    /// A connection beside the file one; `{L}` is a name of 64 characters.
    connection: &'static str,
    rest: &'static str,
    /// The paths of the refusal; none when the file is read.
    want: &'static [&'static str],
}

const NAMED: &[Named] = &[
    Named {
        name: "a connection",
        connection: "Control: {type: file, path: d}",
        rest: "",
        want: &["connections.Control"],
    },
    Named {
        name: "a connection with a reserved name",
        connection: "default: {type: file, path: d}",
        rest: "",
        want: &["connections.default"],
    },
    Named {
        name: "a connection with a name too long",
        connection: "{L}: {type: file, path: d}",
        rest: "",
        want: &["connections.a234567890123456789012345678901234567890123456789012345678901234"],
    },
    Named {
        name: "a connection with a number for a name",
        connection: "1: {type: file, path: d}",
        rest: "",
        want: &["connections.1"],
    },
    Named {
        name: "a connection with a control character",
        connection: "\"a\\tb\": {type: file, path: d}",
        rest: "",
        want: &["connections.ab"],
    },
    Named {
        name: "a connection with no adapter that flags use",
        connection: "a:b: {type: http}",
        rest: "flagSets: {sources: [{connection: 'a:b', key: a.yaml}]}",
        want: &["connections.a"],
    },
    Named {
        name: "a connection that breaks another rule too",
        connection: "a:b: {type: valkey}",
        rest: "",
        want: &["connections.a"],
    },
    Named {
        name: "an exporter",
        connection: "",
        rest: "exporters: {Usage: {kind: valkey, eventType: usage, connection: fs}}",
        want: &["exporters.Usage"],
    },
    Named {
        name: "an exporter with a reserved name",
        connection: "",
        rest: "exporters: {default: {kind: valkey, eventType: usage, connection: fs}}",
        want: &["exporters.default"],
    },
    Named {
        name: "an exporter that does not decode",
        connection: "",
        rest: "exporters: {a:b: x}",
        want: &["exporters.a"],
    },
    Named {
        name: "an exporter of a kind with no adapter",
        connection: "",
        rest: "exporters: {a:b: {kind: file}}",
        want: &["exporters.a"],
    },
    Named {
        name: "both, each told",
        connection: "B: {type: file, path: d}",
        rest: "exporters: {C: {kind: file}}",
        want: &["connections.B", "exporters.C"],
    },
    Named {
        name: "the longest name",
        connection: "a23456789012345678901234567890123456789012345678901234567890-23: {type: file, path: d}",
        rest: "",
        want: &[],
    },
];

/// `validator.name` (`validate.go`): one rule for the name of a connection and of an exporter, told before anything else
/// about the entry, so no later text holds a name that breaks it.
#[test]
fn a_bad_name_is_refused_before_anything_else_about_its_entry() {
    let long = "a234567890123456789012345678901234567890123456789012345678901234";
    for case in NAMED {
        let beside = if case.connection.is_empty() {
            String::new()
        } else {
            format!(", {}", case.connection.replace("{L}", long))
        };
        let yaml = format!("{HEAD}connections: {{{FS}{beside}}}\n{}\n", case.rest);
        let told = semaffore_testhelpers::bootstrap(&yaml)
            .map(|_| ())
            .map_err(|e| e.to_string())
            .err()
            .unwrap_or_default();
        assert_eq!(
            told.matches("does not match").count() + told.matches("is reserved").count(),
            case.want.len(),
            "{}: {told}",
            case.name
        );
        for path in case.want {
            assert!(told.contains(&format!("{path}: ")), "{}: {told}", case.name);
        }
        assert_eq!(
            told.is_empty(),
            case.want.is_empty(),
            "{}: {told}",
            case.name
        );
    }
}

#[test]
fn an_unknown_key_beside_a_secret_keeps_its_place() {
    struct Case {
        name: &'static str,
        yaml: &'static str,
        want: &'static str,
    }
    let cases = [
        Case {
            name: "in a secret reference",
            yaml: "version: 2\nconnections:\n  v: {type: valkey, addresses: ['h:1'], password: {other: x}}\n",
            want: "connections.v",
        },
        Case {
            name: "under auth",
            yaml: "version: 2\nauth:\n  other: x\n",
            want: "auth",
        },
    ];
    for case in cases {
        let error = semaffore_testhelpers::bootstrap(case.yaml)
            .map(|_| ())
            .map_err(|e| e.to_string());
        let told = error.err().unwrap_or_default();
        assert!(
            told.contains(case.want) && told.contains("line"),
            "{}: {told}",
            case.name
        );
    }
}

#[test]
fn a_glued_key_is_told_up_to_its_colon() {
    struct Case {
        name: &'static str,
        /// What is told of a document.
        told: fn(&str) -> String,
        yaml: &'static str,
        want: &'static str,
    }
    let bootstrap = |yaml: &str| match semaffore_testhelpers::bootstrap(yaml) {
        Ok(read) => format!(
            "{:?}",
            read.ignored
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
        ),
        Err(error) => error.to_string(),
    };
    let cases = [
        Case {
            name: "an unknown field",
            told: bootstrap,
            yaml: "version: 2\nflags: {password:{M}}\n",
            want: "unknown field `password`",
        },
        Case {
            name: "a control character and a long name",
            told: bootstrap,
            yaml: "version: 2\nflags: {\"a\\tbcdefghijabcdefghijabcdefghijabcdefghijabcdefghijabcdefghijabcd{M}\": x}\n",
            want: "unknown field `abcdefghijabcdefghijabcdefghijabcdefghijabcdefghijabcdefghijabcd`",
        },
        Case {
            name: "an unknown client option",
            told: bootstrap,
            yaml: "version: 2\nflags: {sources: [{connection: v, key: a.yaml}]}\nconnections: {v: {type: valkey, addresses: ['h:1'], client: {password:{M}}}}\n",
            want: "connections.v.client.password: unknown key",
        },
    ];
    for case in cases {
        let told = (case.told)(&case.yaml.replace("{M}", MARKER));
        assert!(
            told.contains(case.want) && !told.contains(MARKER),
            "{}: {told}",
            case.name
        );
    }
}

/// Flag and segments files hold no secret, and a key with a `:` is a legitimate one: an unknown field is told in full, as
/// semaphore tells it (`walkMapping`, `sanitizeUnknownFieldPath`).
#[test]
fn an_unknown_field_of_a_flag_or_segments_file_keeps_its_colon() {
    let flags = "ns:f: {variations: {a: 1}, defaultRule: {variation: a}, 'a:1': x, 'a:2': y}\n";
    let (_, unknown) = Flags::from_yaml_noting(flags).expect("the file is read");
    assert_eq!(unknown.paths(), ["ns:f.a:1", "ns:f.a:2"]);

    let segments = "apiVersion: semaphore/v1\nkind: Segments\nsegments: []\n'a:1': x\n'a:2': y\n";
    let (_, unknown) = SegmentsDocument::from_yaml_noting(segments).expect("the document is read");
    assert_eq!(unknown.paths(), ["a:1", "a:2"]);
}

#[test]
fn a_long_variable_name_is_cut_in_debug() {
    for key in ["fromEnv", "fromEnvB64", "fromFile"] {
        let name = format!("{}{MARKER}", "A".repeat(64));
        let yaml = format!(
            "{HEAD}connections: {{{FS}, v: {{type: valkey, addresses: ['h:1'], password: {{{key}: {name}}}}}}}\n"
        );
        let told = format!("{:?}", semaffore_testhelpers::bootstrap(&yaml));
        assert!(
            told.contains(&"A".repeat(64)) && !told.contains(MARKER),
            "{key}: {told}"
        );
    }
}
