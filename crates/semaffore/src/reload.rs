//! SIGHUP: the bootstrap file is read again (semaphore `relay.reload`, `Core.Reload`).
//!
//! semaphore applies `flagSets.sources` and `auth.adminKeys` in place. This relay has no admin API, and its poll lanes
//! are built once at the start, so a changed source list is read and checked here and applied at the next restart.

use std::path::Path;

use semaffore_config::{Bootstrap, ConfigError, Overrides};

use crate::app::RunError;

/// What a file that could be read and checked changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The flag sources are the ones that run.
    Unchanged,
    /// The flag sources differ: the running ones stay until a restart.
    NeedsRestart,
}

impl Outcome {
    /// The log line of the outcome.
    #[must_use]
    pub const fn line(self) -> &'static str {
        match self {
            Self::Unchanged => {
                "reload: the bootstrap file was read again, the flag sources are the ones that run"
            }
            Self::NeedsRestart => {
                "reload: the flag sources of the bootstrap file changed; this relay applies them at a restart, the running sources stay"
            }
        }
    }
}

/// Read the file again with the same flags and variables as the start, and check it against what runs.
///
/// # Errors
/// [`RunError`] when the file cannot be read, does not load, or names a connection that does not run: the relay keeps
/// its settings.
pub async fn read_again(
    config: &Path,
    overrides: &Overrides,
    running: &Bootstrap,
) -> Result<Outcome, RunError> {
    let text = tokio::fs::read_to_string(config).await?;
    let next = Bootstrap::from_yaml_with(&text, overrides)?;
    for name in connections_named(&next) {
        if !running.connections.contains_key(name) {
            return Err(RunError::Config(ConfigError::Invalid {
                path: "flagSets.sources".to_owned(),
                reason: "unknown connection: a reload cannot add a connection".to_owned(),
            }));
        }
    }
    if sources_of(&next) == sources_of(running) {
        Ok(Outcome::Unchanged)
    } else {
        Ok(Outcome::NeedsRestart)
    }
}

type Sources<'a> = (
    Option<&'a [semaffore_config::FlagSetSource]>,
    Option<&'a semaffore_config::DefaultFlagSet>,
);

fn sources_of(boot: &Bootstrap) -> Sources<'_> {
    (
        boot.flag_sets.as_ref().map(|f| f.sources.as_slice()),
        boot.flags.as_ref(),
    )
}

fn connections_named(boot: &Bootstrap) -> Vec<&str> {
    let mut names: Vec<&str> = boot
        .flag_sets
        .iter()
        .flat_map(|f| f.sources.iter())
        .map(|s| s.connection.as_str())
        .collect();
    names.extend(
        boot.flags
            .iter()
            .flat_map(|f| f.sources.iter())
            .map(|s| s.connection.as_str()),
    );
    names
}
