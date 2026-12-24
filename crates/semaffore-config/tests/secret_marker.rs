//! A secret written into the bootstrap file, in its place or in a wrong shape, shows in nothing the reading tells: no
//! error, no `Debug` of an accepted document, no name of an ignored key.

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
