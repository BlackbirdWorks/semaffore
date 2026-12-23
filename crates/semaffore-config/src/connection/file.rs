//! The `file` connection: its settings and every rule of the bootstrap file about them.

use serde::Deserialize;

use super::Serves;
use crate::bootstrap::Startup;
use crate::error::ConfigError;
use crate::rules::{filled, require};

/// A `file` connection: a directory that holds the flag set objects (semaphore `FileConnection`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
#[non_exhaustive]
pub struct FileConnection {
    /// Requests per second limit.
    pub max_requests_per_second: Option<i64>,
    /// Root directory; object keys are resolved below it and cannot leave it.
    pub path: Option<String>,
    /// Startup mode; only `skip` is taken (nothing to wait for).
    #[serde(default, deserialize_with = "crate::rules::skip_only")]
    pub startup: Option<Startup>,
}

impl FileConnection {
    /// Flag and segments files are read from a directory.
    pub(super) const SERVES: Serves = Serves {
        flags: true,
        segments: false,
        usage: false,
    };

    pub(super) fn check(&self, name: &str, errs: &mut Vec<ConfigError>) {
        let conn = self;
        require(
            format!("connections.{name}.path"),
            filled(conn.path.as_deref()),
            errs,
        );
    }
}
