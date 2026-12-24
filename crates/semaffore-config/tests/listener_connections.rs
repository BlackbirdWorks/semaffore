//! `server.listeners[].maxConnections`, a key of this relay alone: a count, off by default.

use std::num::NonZeroUsize;

use semaffore_config::{Bootstrap, ConfigError, Listener, Overrides};

fn cap_of(keys: &str) -> Result<Option<NonZeroUsize>, ConfigError> {
    let text = format!(
        "version: 2\nconnections:\n  c: {{type: file, path: /x}}\nflagSets:\n  sources: [{{connection: c}}]\nserver:\n  listeners:\n    - {{name: api, address: \":1031\"{keys}}}\n"
    );
    let bootstrap = Bootstrap::from_yaml_with(&text, &Overrides::default())?;
    Ok(bootstrap
        .server
        .listeners
        .first()
        .and_then(Listener::connection_cap))
}

#[test]
fn a_count_is_the_cap_and_zero_or_nothing_is_none() {
    let cases = [
        ("unset", "", None),
        ("null", ", maxConnections: null", None),
        ("zero", ", maxConnections: 0", None),
        ("a count", ", maxConnections: 500", NonZeroUsize::new(500)),
    ];
    for (name, keys, want) in cases {
        assert_eq!(cap_of(keys).unwrap(), want, "{name}");
    }
}

#[test]
fn a_negative_count_is_refused_by_its_path() {
    assert_eq!(
        cap_of(", maxConnections: -1").unwrap_err().to_string(),
        "server.listeners[0].maxConnections: expected zero (no cap) or more"
    );
}
