//! A secret written into the bootstrap file, in its place or in a wrong shape, shows in nothing the reading tells: no
//! error, no `Debug` of an accepted document, no name of an ignored key.

use semaffore_config::{Flags, SegmentsDocument, SetFile};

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
        "a password glued to the name of an exporter that has no valkey connection",
        "exporters: {password:{M}: {kind: valkey, eventType: usage, connection: fs}}",
    ),
];

#[test]
fn a_secret_is_told_nowhere() {
    let mut shown = Vec::new();
    for case in CASES {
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
        if told.contains(MARKER) {
            shown.push(format!("{}: {told}", case.name));
        }
    }
    assert!(shown.is_empty(), "{shown:#?}");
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
        rest: "exporters: {a:b: {x: 1}}",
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
    let set_file = |yaml: &str| match SetFile::from_yaml(yaml) {
        Ok(_) => "read".to_owned(),
        Err(error) => error.to_string(),
    };
    let cases = [
        Case {
            name: "an unknown field",
            told: bootstrap,
            yaml: "version: 2\nflags: {password:{M}}\n",
            want: "unknown field, expected one of",
        },
        Case {
            name: "a control character and a long name",
            told: bootstrap,
            yaml: "version: 2\n\"a\\tbcdefghijabcdefghijabcdefghijabcdefghijabcdefghijabcdefghijabcd{M}\": x\n",
            want: "unknown field, expected one of",
        },
        Case {
            name: "a key pasted beside the API keys of the flags block",
            told: bootstrap,
            yaml: "version: 2\nflags:\n  apiKeys:\n  {M}:\n",
            want: "flags: unknown field, expected one of",
        },
        Case {
            name: "a key pasted beside the API keys of a flag set file",
            told: set_file,
            yaml: "public: false\napiKeys:\n{M}:\n",
            want: "unknown field, expected one of",
        },
        Case {
            name: "a pasted text that is no identifier",
            told: bootstrap,
            yaml: "version: 2\n\"{M} {M}\": x\n",
            want: "unknown field, expected one of",
        },
        Case {
            name: "a plain mistyped name",
            told: bootstrap,
            yaml: "version: 2\nstartTimout: 1s\n",
            want: "unknown field `startTimout` (did you mean `startTimeout`?), expected one of",
        },
        Case {
            name: "an ignored key",
            told: bootstrap,
            yaml: "version: 2\nflags: {sources: [{connection: v, key: a.yaml}]}\nconnections: {v: {type: valkey, addresses: ['h:1'], client: {password:{M}}}}\n",
            want: "connections.v.client.password\"",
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

/// Flag and segments files follow the same rule: a key that is no typo of a field of its place is not told.
#[test]
fn an_unknown_key_of_a_flag_or_segments_file_is_not_told() {
    let flags = "ns:f: {variations: {a: 1}, defaultRule: {variation: a}, 'a:1': x, 'a:2': y}\n";
    let (_, unknown) = Flags::from_yaml_noting(flags).expect("the file is read");
    assert_eq!(
        unknown.paths(),
        ["ns:f.(name not shown)", "ns:f.(name not shown)"]
    );

    let segments = "apiVersion: semaphore/v1\nkind: Segments\nsegments: []\n'a:1': x\n";
    let (_, unknown) = SegmentsDocument::from_yaml_noting(segments).expect("the document is read");
    assert_eq!(unknown.paths(), ["(name not shown)"]);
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

/// Secrets as they are written by mistake, held as base64: a password of letters and digits, the shape of an AWS access
/// key id, a UUID, and a password of letters alone.
const PASSWORD_LIKE: &str = "aFVudGVyVHdvWnEwOVhsNw==";
const ACCESS_KEY_LIKE: &str = "QUtJQVFIN1pNTlQ0VlI4QkQyS0w=";
const UUID_LIKE: &str = "M2Y5YzFiN2UtNGEyZC00ZThmLTliMTYtNWQwYzJhNzdlNDEx";
const LETTERS_ONLY: &str = "Y29ycmVjdGhvcnNlYmF0dGVyeQ==";

/// A name that no field knows is not told anywhere, whatever it stands beside: it may be a secret.
#[test]
fn a_secret_written_where_a_name_belongs_is_never_told() {
    use base64::Engine as _;
    struct Case {
        name: &'static str,
        told: fn(&str) -> String,
        yaml: &'static str,
    }
    let bootstrap = |yaml: &str| format!("{:?}", semaffore_testhelpers::bootstrap(yaml));
    let set_file = |yaml: &str| format!("{:?}", SetFile::from_yaml(yaml).map(|_| "read"));
    let segments = |yaml: &str| {
        format!(
            "{:?}",
            SegmentsDocument::from_yaml_noting(yaml).map(|(_, unknown)| unknown)
        )
    };
    let flags = |yaml: &str| {
        format!(
            "{:?}",
            Flags::from_yaml_noting(yaml).map(|(_, unknown)| unknown)
        )
    };
    let case = |name, told, yaml| Case { name, told, yaml };
    let cases = [
        case(
            "a valkey connection",
            bootstrap,
            "version: 2\nconnections:\n  v:\n    type: valkey\n    addresses: ['h:1']\n    password:\n    {S}:\n",
        ),
        case(
            "s3 credentials",
            bootstrap,
            "version: 2\nconnections:\n  s:\n    type: s3\n    region: r\n    credentials:\n      accessKeyId:\n      {S}:\n",
        ),
        case(
            "the top of the bootstrap file",
            bootstrap,
            "version: 2\n{S}:\n",
        ),
        case(
            "a value at the depth of the connections",
            bootstrap,
            "version: 2\nconnections:\n  v: {type: valkey, addresses: ['h:1']}\n  {S}:\n",
        ),
        case(
            "a value at the depth of the exporters",
            bootstrap,
            "version: 2\nexporters:\n  {S}:\n",
        ),
        case(
            "a key of a client block",
            bootstrap,
            "version: 2\nflags: {sources: [{connection: v, key: a.yaml}]}\nconnections: {v: {type: valkey, addresses: ['h:1'], client: {{S}: x}}}\n",
        ),
        case(
            "a connection name of a source",
            bootstrap,
            "version: 2\nflags: {sources: [{connection: '{S}', key: a.yaml}]}\nconnections: {v: {type: valkey, addresses: ['h:1']}}\n",
        ),
        case(
            "a flag set file",
            set_file,
            "public: false\napiKeys:\n{S}:\n",
        ),
        case(
            "a segments file",
            segments,
            "apiVersion: semaphore/v1\nkind: Segments\nsegments: [{name: a, members: [u], {S}: 1}]\n{S}:\n",
        ),
        case(
            "a flag file",
            flags,
            "f: {variations: {a: 1}, defaultRule: {variation: a, {S}: 1}, {S}: 1}\n",
        ),
    ];
    for encoded in [PASSWORD_LIKE, ACCESS_KEY_LIKE, UUID_LIKE, LETTERS_ONLY] {
        let secret = String::from_utf8(
            base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .expect("base64"),
        )
        .expect("text");
        for case in &cases {
            let told = (case.told)(&case.yaml.replace("{S}", &secret));
            assert!(
                !told
                    .to_ascii_lowercase()
                    .contains(&secret.to_ascii_lowercase()),
                "{}: {told}",
                case.name
            );
        }
    }
}

/// A typo of a real setting is told, with the setting.
#[test]
fn a_mistyped_setting_is_named_with_the_one_that_was_meant() {
    struct Case {
        yaml: &'static str,
        want: &'static str,
    }
    let cases = [
        Case {
            yaml: "version: 2\nserver: {listeners: [{adress: ':1'}]}\n",
            want: "unknown field `adress` (did you mean `address`?)",
        },
        Case {
            yaml: "version: 2\nstartTimout: 1s\n",
            want: "unknown field `startTimout` (did you mean `startTimeout`?), expected one of",
        },
        Case {
            yaml: "version: 2\nexporters: {u: {kind: valkey, connection: v, maxbytes: 1}}\n",
            want: "unknown field `maxbytes` (did you mean `maxBytes`?)",
        },
    ];
    for case in cases {
        let told = format!("{:?}", semaffore_testhelpers::bootstrap(case.yaml));
        assert!(told.contains(case.want), "{}: {told}", case.yaml);
    }
    let (_, unknown) =
        Flags::from_yaml_noting("f: {variations: {a: 1}, defaultRul: {variation: a}}")
            .expect("the file is read");
    assert_eq!(
        unknown.paths(),
        ["f.defaultRul (did you mean `defaultRule`?)"]
    );
}

/// `q7Kd0zPr4mVx`: the shape of a password, held as base64.
const SECRET_SHAPED_B64: &str = "cTdLZDB6UHI0bVZ4";

/// The names semaphore knows under `client` are told, of each kind of connection that reads the block; a name that is
/// none of them is not.
#[test]
fn the_client_settings_of_semaphore_are_named_among_the_ignored_keys() {
    use base64::Engine as _;
    struct Row {
        name: &'static str,
        connection: &'static str,
        told: &'static [&'static str],
    }
    let rows = [
        Row {
            name: "valkey",
            connection: "type: valkey, addresses: ['h:1'], client: {maxFlushDelay: 20us, blockingPoolSize: 32, PipelineMultiplex: 2, {S}: x}",
            told: &["maxFlushDelay", "blockingPoolSize", "PipelineMultiplex"],
        },
        Row {
            name: "s3",
            connection: "type: s3, region: r, bucket: b, client: {useFIPSEndpoint: true, requestMinCompressSizeBytes: 1, http: {maxIdleConns: 2}, {S}: x}",
            told: &["useFIPSEndpoint", "requestMinCompressSizeBytes", "http"],
        },
    ];
    let secret = String::from_utf8(
        base64::engine::general_purpose::STANDARD
            .decode(SECRET_SHAPED_B64)
            .expect("base64"),
    )
    .expect("text");
    for row in rows {
        let yaml = format!("{HEAD}connections:\n  {FS}\n  v: {{{}}}\n", row.connection)
            .replace("{S}", &secret);
        let bootstrap = semaffore_testhelpers::bootstrap(&yaml).expect(row.name);
        let told = format!(
            "{:?} {:?}",
            bootstrap
                .ignored
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            bootstrap.connections
        );
        for key in row.told {
            assert!(
                told.contains(&format!("connections.v.client.{key}\"")),
                "{}: {key}: {told}",
                row.name
            );
        }
        assert!(
            told.contains("connections.v.client.(name not shown)\""),
            "{}: {told}",
            row.name
        );
        assert!(!told.contains(&secret), "{}: {told}", row.name);
    }
}
