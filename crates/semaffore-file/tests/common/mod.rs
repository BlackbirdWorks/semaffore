//! The helpers that the rows of this crate share.

#![cfg(test)]

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use semaffore_file::StateDir;
use semaffore_testhelpers::FixedClock;

/// The cache directory at `dir`, on a clock that stands at the epoch.
#[must_use]
pub fn state_dir(dir: impl Into<PathBuf>) -> StateDir {
    StateDir::new(dir, Arc::new(FixedClock(jiff::Timestamp::UNIX_EPOCH)))
}

/// Sets the permission bits of `path`.
///
/// # Panics
/// When they cannot be set.
pub fn mode(path: &Path, mode: u32) {
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
}
