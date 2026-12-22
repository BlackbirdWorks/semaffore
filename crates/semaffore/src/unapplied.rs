//! The start log of the keys that are ignored (see [`semaffore_config::Bootstrap::ignored`]).

use semaffore_config::IgnoredKey;

/// The most paths one line holds.
const SHOWN: usize = 20;

/// Logs the ignored keys in one `warn` line, by path, never by value; nothing when there are none.
pub fn warn(ignored: &[IgnoredKey]) {
    if ignored.is_empty() {
        return;
    }
    let keys: Vec<String> = ignored
        .iter()
        .take(SHOWN)
        .map(ToString::to_string)
        .collect();
    tracing::warn!(
        keys = %keys.join(","),
        total = ignored.len(),
        "bootstrap keys not supported by this relay are ignored"
    );
}
