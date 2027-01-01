//! `server.listeners[].maxConnections`, a key of this relay alone: a count, off by default.

use rstest::rstest;
use std::num::NonZeroUsize;

use semaffore_config::{Bootstrap, ConfigError, Listener, Overrides};

fn cap_of(keys: &str) -> Result<Option<NonZeroUsize>, ConfigError> {
    let text = include_str!("../fixtures/listener_connections_01.txt").replace("@keys@", keys);
    let bootstrap = Bootstrap::from_yaml_with(&text, &Overrides::default())?;
    Ok(bootstrap
        .server
        .listeners
        .first()
        .and_then(Listener::connection_cap))
}

const NEGATIVE: (&str, &str) = (
    "server.listeners[0].maxConnections",
    "expected zero (no cap) or more",
);

#[rstest]
#[case::unset("", Ok(None))]
#[case::null(", maxConnections: null", Ok(None))]
#[case::zero(", maxConnections: 0", Ok(None))]
#[case::a_count(", maxConnections: 500", Ok(NonZeroUsize::new(500)))]
#[case::a_negative_count_is_refused_by_its_path(", maxConnections: -1", Err(NEGATIVE))]
fn connection_cap(#[case] keys: &str, #[case] want: Result<Option<NonZeroUsize>, (&str, &str)>) {
    let got = cap_of(keys).map_err(|error| match error {
        ConfigError::Invalid { path, reason } => (path, reason),
        other => (String::new(), format!("another variant: {other}")),
    });
    assert_eq!(
        got,
        want.map_err(|(path, reason)| (path.into(), reason.into()))
    );
}
