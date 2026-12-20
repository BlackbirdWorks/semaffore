//! A listener or server setting that this relay does not serve is refused by its key path (never a value), for the main and
//! the ops listener alike; the same listener without it loads.

use semaffore_config::{Bootstrap, ConfigError};

const SETTINGS: [(&str, &str, &str); 7] = [
    (
        "self signed",
        "tls: {selfSigned: {hosts: [localhost]}}",
        "server.listeners[0].tls",
    ),
    ("empty tls block", "tls: {}", "server.listeners[0].tls"),
    (
        "certificate files",
        "tls: {certFile: a.pem, keyFile: b.pem}",
        "server.listeners[0].tls",
    ),
    (
        "certificate references",
        "tls: {cert: {fromEnv: C}, key: {fromEnv: K}}",
        "server.listeners[0].tls",
    ),
    (
        "minimum version",
        "tls: {minVersion: \"1.3\"}",
        "server.listeners[0].tls",
    ),
    (
        "h2 is HTTP/2 over TLS",
        "protocols: [http1, h2]",
        "server.listeners[0].protocols[1]",
    ),
    (
        "tls with h2",
        "protocols: [h2], tls: {selfSigned: {}}",
        "server.listeners[0].tls",
    ),
];

fn listener(role: &str, extra: &str) -> Result<Bootstrap, ConfigError> {
    Bootstrap::from_yaml(&format!(
        "version: 2\nserver:\n  listeners:\n    - {{name: a, role: {role}, address: \"127.0.0.1:0\", {extra}}}\n"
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
fn a_main_or_ops_listener_with_tls_is_refused() {
    for role in ["api", "ops"] {
        for (name, extra, key) in SETTINGS {
            assert_eq!(
                refused_key(listener(role, extra)).as_deref(),
                Some(key),
                "{role}, {name}"
            );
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
    assert!(text.contains("server.listeners[0].tls"), "{text}");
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
        (
            "config sync",
            "configSync: {minInterval: 5s}",
            "server.configSync",
        ),
    ];
    for (name, yaml, key) in rows {
        let result = Bootstrap::from_yaml(&format!("version: 2\nserver:\n  {yaml}\n"));
        assert_eq!(refused_key(result).as_deref(), Some(key), "{name}");
    }
}
