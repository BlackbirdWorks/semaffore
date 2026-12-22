//! The start log of the keys that are ignored (see [`semaffore_config::Bootstrap::ignored`]).

use semaffore_config::IgnoredKey;

/// The most paths one line holds; `more` counts the rest.
const SHOWN: usize = 200;

/// Logs the ignored keys in one `warn` line, sorted, by path, never by value; nothing when there are none.
pub fn warn(ignored: &[IgnoredKey]) {
    if ignored.is_empty() {
        return;
    }
    let mut keys: Vec<String> = ignored.iter().map(ToString::to_string).collect();
    keys.sort_unstable();
    let more = keys.len().saturating_sub(SHOWN);
    keys.truncate(SHOWN);
    tracing::warn!(
        keys = %keys.join(","),
        total = ignored.len(),
        more,
        "bootstrap keys not supported by this relay are ignored"
    );
}
