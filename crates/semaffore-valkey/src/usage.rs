//! The key layout of the usage counters, equal to semaphore `internal/usagekit/layout` (`layout.go`, version `v1`).
//!
//! For a flag set `tenant` and the default prefix, all in UTC:
//!
//! ```text
//! semaphore:usage:v1:{tenant}:h:2026-12-09T14   hash flag key -> count of that hour
//! semaphore:usage:v1:{tenant}:d:2026-12-09      hash flag key -> count of that day
//! semaphore:usage:v1:{tenant}:last              sorted set flag key -> last use (Unix seconds)
//! semaphore:usage:v1:{tenant}:m:<instance>      delivery marker of one exporter instance
//! semaphore:usage:v1:retention                  JSON note of the retentions (no hash tag)
//! ```

use jiff::Timestamp;
use thiserror::Error;

/// The prefix of every key unless another is set (Go `layout.DefaultPrefix`).
pub const DEFAULT_PREFIX: &str = "semaphore:usage";
const VERSION: &str = "v1";

/// A key prefix that cannot be used.
#[derive(Debug, Error, PartialEq, Eq)]
#[error("usage: key prefix must not hold a brace")]
pub struct InvalidPrefix;

/// The keys of the usage store (Go `layout.Layout`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Layout {
    prefix: String,
}

impl Layout {
    /// The layout of a prefix; empty takes [`DEFAULT_PREFIX`].
    ///
    /// # Errors
    /// [`InvalidPrefix`] for a prefix with a brace (Go `ErrInvalidKeyPrefix`).
    pub fn new(prefix: &str) -> Result<Self, InvalidPrefix> {
        if prefix.contains(['{', '}']) {
            return Err(InvalidPrefix);
        }
        let prefix = if prefix.is_empty() {
            DEFAULT_PREFIX
        } else {
            prefix
        };
        Ok(Self {
            prefix: prefix.to_owned(),
        })
    }

    fn tag(&self, flag_set: &str) -> String {
        format!("{}:{VERSION}:{{{}}}:", self.prefix, escape(flag_set))
    }

    /// The hourly bucket of the instant (Unix seconds): `...:h:2026-12-09T14`.
    #[must_use]
    pub fn hour_key(&self, flag_set: &str, at: Timestamp) -> String {
        format!("{}h:{}", self.tag(flag_set), at.strftime("%Y-%m-%dT%H"))
    }

    /// The daily bucket of the instant: `...:d:2026-12-09`.
    #[must_use]
    pub fn day_key(&self, flag_set: &str, at: Timestamp) -> String {
        format!("{}d:{}", self.tag(flag_set), at.strftime("%Y-%m-%d"))
    }

    /// The sorted set of last uses.
    #[must_use]
    pub fn last_key(&self, flag_set: &str) -> String {
        format!("{}last", self.tag(flag_set))
    }

    /// The delivery marker key of one exporter instance.
    #[must_use]
    pub fn marker_key(&self, flag_set: &str, instance: &str) -> String {
        format!("{}m:{instance}", self.tag(flag_set))
    }

    /// The retentions note (no hash tag).
    #[must_use]
    pub fn retention_key(&self) -> String {
        format!("{}:{VERSION}:retention", self.prefix)
    }
}

/// `%`, `{` and `}` as `%25`, `%7B`, `%7D`; an empty name as `%` (Go `escape`).
fn escape(name: &str) -> String {
    if name.is_empty() {
        return "%".to_owned();
    }
    name.replace('%', "%25")
        .replace('{', "%7B")
        .replace('}', "%7D")
}
