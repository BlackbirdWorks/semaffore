//! The start log of the keys that are ignored (see [`semaffore_config::Bootstrap::ignored`]).

use semaffore_config::{IgnoredKey, printable};
use std::path::Path;

/// The most paths one line holds; `more` counts the rest.
const SHOWN: usize = 200;

/// Logs the ignored keys of `file` in one `warn` line, sorted, by path, never by value; nothing when there are none.
///
/// A `server.collector` that is not applied because in-process evaluation is off has a line of its own, and so have the
/// settings of `server.streams` while no stream is on, and those that nothing uses while one is.
pub fn warn(ignored: &[IgnoredKey], file: &Path) {
    if ignored.contains(&IgnoredKey::CollectorOff) {
        tracing::warn!(
            "server.collector is not applied: the data collector is served only with server.inProcessEvaluation"
        );
    }
    if ignored.contains(&IgnoredKey::StreamsOff) {
        tracing::warn!(
            "server.streams is not applied: no change stream is on (server.streams.sse.enabled, server.streams.websocket.enabled)"
        );
    }
    let unused: Vec<String> = ignored
        .iter()
        .filter(|key| matches!(key, IgnoredKey::StreamUnused(_)))
        .map(ToString::to_string)
        .collect();
    if !unused.is_empty() {
        tracing::warn!(
            not_applied = %unused.join(","),
            "server.streams settings have no effect: their stream is off or not advertised"
        );
    }
    let mut keys: Vec<String> = ignored
        .iter()
        .filter(|key| {
            !matches!(
                key,
                IgnoredKey::CollectorOff | IgnoredKey::StreamsOff | IgnoredKey::StreamUnused(_)
            )
        })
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
        file = %printable(&file.display().to_string()),
        keys = %keys.join(","),
        total,
        more,
        "bootstrap keys not supported by this relay are ignored"
    );
}
