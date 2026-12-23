//! The `tls` block and the protocols of a listener load with semaphore's validation and error texts, for the main and the
//! ops listener alike; the unix socket keys of `server` stay refused by their key path (never a value).

use semaffore_config::{Bootstrap, ConfigError};

const SERVED: [(&str, &str); 10] = [
    (
        "self signed",
        "tls: {selfSigned: {hosts: [localhost, 10.0.0.1, \"*.example.com\"]}}",
    ),
    ("empty tls block", "tls: {}"),
    (
        "certificate files",
        "tls: {certFile: a.pem, keyFile: b.pem}",
    ),
    (
        "certificate references",
        "tls: {cert: {fromEnv: C}, key: {fromEnvB64: K}}",
    ),
    ("minimum version 1.3", "tls: {minVersion: \"1.3\"}"),
    (
        "empty minimum version is the default",
        "tls: {minVersion: \"\"}",
    ),
    ("minimum version 1.2", "tls: {minVersion: \"1.2\"}"),
    (
        "h2 alone is TLS with a generated certificate",
        "protocols: [http1, h2]",
    ),
    ("tls with h2", "protocols: [h2], tls: {selfSigned: {}}"),
    (
        "h2 with files",
        "protocols: [h2], tls: {certFile: a.pem, keyFile: b.pem}",
    ),
];

const BAD: [(&str, &str, &str); 15] = [
    (
        "files and references",
        "tls: {certFile: a.pem, keyFile: b.pem, cert: {fromEnv: C}, key: {fromEnv: K}}",
        "server.listeners[0].tls: one source only: certFile and keyFile, or cert and key, or none for a self-signed certificate",
    ),
    (
        "cert file without key file",
        "tls: {certFile: a.pem}",
        "server.listeners[0].tls.keyFile: certFile and keyFile go together",
    ),
    (
        "key file without cert file",
        "tls: {keyFile: a.pem}",
        "server.listeners[0].tls.certFile: certFile and keyFile go together",
    ),
    (
        "cert without key",
        "tls: {cert: {fromEnv: C}}",
        "server.listeners[0].tls.key: cert and key go together",
    ),
    (
        "key without cert",
        "tls: {key: {fromEnv: K}}",
        "server.listeners[0].tls.cert: cert and key go together",
    ),
    (
        "cert from a file",
        "tls: {cert: {fromFile: c.pem}, key: {fromFile: k.pem}}",
        "server.listeners[0].tls.cert: fromFile is not accepted here: use certFile and keyFile, which are read again when the files change",
    ),
    (
        "self signed with files",
        "tls: {certFile: a.pem, keyFile: b.pem, selfSigned: {}}",
        "server.listeners[0].tls.selfSigned: only without certFile, keyFile, cert and key",
    ),
    (
        "bad host",
        "tls: {selfSigned: {hosts: [\"bad host\"]}}",
        "server.listeners[0].tls.selfSigned.hosts[0]: expected a DNS name or an IP address",
    ),
    (
        "bad minimum version",
        "tls: {minVersion: \"1.1\"}",
        "server.listeners[0].tls.minVersion: expected one of: 1.2, 1.3",
    ),
    (
        "h2c with tls",
        "protocols: [h2c], tls: {}",
        "server.listeners[0].protocols[0]: h2c is HTTP/2 over cleartext: not with tls or h2 (use h2)",
    ),
    (
        "h2c with h2",
        "protocols: [h2c, h2]",
        "server.listeners[0].protocols[0]: h2c is HTTP/2 over cleartext: not with tls or h2 (use h2)",
    ),
    (
        "duplicate protocol",
        "protocols: [http1, http1]",
        "server.listeners[0].protocols[1]: same protocol as protocols[0]",
    ),
    (
        "secret with two forms",
        "tls: {cert: {fromEnv: C, fromEnvB64: D}, key: {fromEnv: K}}",
        "server.listeners[0].tls.cert: a secret takes exactly one of fromEnv, fromEnvB64, fromFile",
    ),
    (
        "secret with an empty and a filled form",
        "tls: {cert: {fromEnv: \"\", fromEnvB64: D}, key: {fromEnv: K}}",
        "server.listeners[0].tls.cert: a secret takes exactly one of fromEnv, fromEnvB64, fromFile",
    ),
    (
        "too many hosts",
        "tls: {selfSigned: {hosts: [a1,a2,a3,a4,a5,a6,a7,a8,a9,b1,b2,b3,b4,b5,b6,b7,b8,b9,c1,c2,c3,c4,c5,c6,c7,c8,c9,d1,d2,d3,d4,d5,d6]}}",
        "server.listeners[0].tls.selfSigned.hosts: expected at most 32 hosts",
    ),
];

/// An ops listener comes with the api listener that the file needs.
fn listener(role: &str, extra: &str) -> Result<Bootstrap, ConfigError> {
    let api = if role == "ops" {
        "    - {name: b, address: \"127.0.0.1:8081\"}\n"
    } else {
        ""
    };
    semaffore_testhelpers::bootstrap(&format!(
        "version: 2\nconnections:\n  fs: {{type: file, path: flags}}\nflags: {{sources: [{{connection: fs, key: a.json}}]}}\nserver:\n  listeners:\n    - {{name: a, role: {role}, address: \"127.0.0.1:8080\", {extra}}}\n{api}"
    ))
}

fn refused_key(result: Result<Bootstrap, ConfigError>) -> Option<String> {
    match result {
        Err(ConfigError::NotSupported { key }) => Some(key),
        Err(other) => Some(format!("other error: {other}")),
        Ok(_) => None,
    }
}

#[test]
fn a_main_or_ops_listener_with_tls_loads() {
    for role in ["api", "ops"] {
        for (name, extra) in SERVED {
            assert_eq!(refused_key(listener(role, extra)), None, "{role}, {name}");
        }
    }
}

#[test]
fn a_bad_tls_setting_is_refused_with_its_key_and_reason() {
    for role in ["api", "ops"] {
        for (name, extra, want) in BAD {
            let text = listener(role, extra).err().map(|e| e.to_string());
            assert_eq!(text.as_deref(), Some(want), "{role}, {name}");
        }
    }
}

#[test]
fn a_listener_without_tls_loads() {
    for role in ["api", "ops"] {
        for extra in ["", "protocols: [http1]", "protocols: [h2c]"] {
            assert_eq!(refused_key(listener(role, extra)), None, "{role}, {extra}");
        }
    }
}

#[test]
fn the_text_names_the_key_and_no_value() {
    let error = listener("ops", "tls: {key: {fromEnv: SECRET_NAME_MARKER}}").err();
    let text = error.map_or_default(|e| e.to_string());
    assert!(text.contains("server.listeners[0].tls.cert"), "{text}");
    assert!(!text.contains("SECRET_NAME_MARKER"), "{text}");
}

#[test]
fn server_keys_this_relay_does_not_serve_are_refused() {
    let rows = [
        (
            "unix socket",
            "unixSocketPath: /run/a.sock",
            "server.unixSocketPath",
        ),
        (
            "unix socket mode",
            "unixSocketMode: \"0660\"",
            "server.unixSocketMode",
        ),
    ];
    for (name, yaml, key) in rows {
        let result = semaffore_testhelpers::bootstrap(&format!("version: 2\nserver:\n  {yaml}\n"));
        assert_eq!(refused_key(result).as_deref(), Some(key), "{name}");
    }
}
