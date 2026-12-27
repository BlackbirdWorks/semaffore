//! The start log of the keys that are ignored (see [`semaffore_config::Bootstrap::ignored`]).

use semaffore_config::IgnoredKey;

/// The most paths one line holds; `more` counts the rest.
const SHOWN: usize = 200;

/// Logs the ignored keys in one `warn` line, sorted, by path, never by value; nothing when there are none. A
/// `server.collector` that is not applied because in-process evaluation is off has a line of its own.
pub fn warn(ignored: &[IgnoredKey]) {
    if ignored.contains(&IgnoredKey::CollectorOff) {
        tracing::warn!(
            "server.collector is not applied: the data collector is served only with server.inProcessEvaluation"
        );
    }
    let mut keys: Vec<String> = ignored
        .iter()
        .filter(|key| **key != IgnoredKey::CollectorOff)
        .map(ToString::to_string)
        .collect();
    if keys.is_empty() {
        return;
    }
    let total = keys.len();
    keys.sort_unstable();
    let more = total.saturating_sub(SHOWN);
    keys.truncate(SHOWN);
    tracing::warn!(
        keys = %keys.join(","),
        total,
        more,
        "bootstrap keys not supported by this relay are ignored"
    );
}
